
const express = require("express");
const router = express.Router();
const { pool } = require("../config/db");
const { redisClient } = require("../config/redis");

// GET /drivers/nearby?lat=12.9716&lng=77.5946
router.get("/nearby", async (req, res) => {
    try {
        const lat = Number(req.query.lat);
        const lng = Number(req.query.lng);

        if (
            req.query.lat === undefined ||
            req.query.lng === undefined ||
            !Number.isFinite(lat) ||
            !Number.isFinite(lng) ||
            lat < -90 ||
            lat > 90 ||
            lng < -180 ||
            lng > 180
        ) {
            return res.status(400).json({
                error: "Valid latitude and longitude are required"
            });
        }

        const nearbyDrivers = await redisClient.geoSearchWith(
            "qc:drivers",
            {
                longitude: lng,
                latitude: lat
            },
            {
                radius: 3,
                unit: "km"
            },
            ["WITHDIST"],
            "ASC"
        );

        const drivers = nearbyDrivers.map((driver) => ({
            driverId: driver.member,
            distance: Number(driver.distance)
        }));

        res.status(200).json({
            count: drivers.length,
            searchRadius: "3 km",
            drivers: drivers
        });

    } catch (error) {
        console.error("Nearby driver search failed:", error);

        res.status(500).json({
            error: "Failed to find nearby drivers"
        });
    }
});

// POST /drivers/:driverId/status

router.post("/:driverId/status", async (req, res) => {
    const { driverId } = req.params;
    const { status } = req.body;

    const allowedStatuses = [
        "AVAILABLE",
        "BUSY",
        "OFFLINE"
    ];

    if (!allowedStatuses.includes(status)) {
        return res.status(400).json({
            success: false,
            message: "Invalid driver status"
        });
    }

    try {
        // Save the permanent status in PostgreSQL first.
        const result = await pool.query(
            `UPDATE drivers
             SET status = $1,
                 updated_at = CURRENT_TIMESTAMP
             WHERE driver_id = $2
             RETURNING driver_id, status`,
            [status, driverId]
        );

        if (result.rowCount === 0) {
            return res.status(404).json({
                success: false,
                message: "Driver not found"
            });
        }

        // Update Redis only after PostgreSQL succeeds.
        await redisClient.set(
            `driver:status:${driverId}`,
            status
        );

        return res.status(200).json({
            success: true,
            message: "Driver status updated successfully",
            driverId: result.rows[0].driver_id,
            status: result.rows[0].status
        });

    } catch (error) {
        console.error("Driver status update failed:", error);

        return res.status(500).json({
            success: false,
            message: "Could not update driver status"
        });
    }
});


// GET /drivers/available?lat=12.9716&lng=77.5946
router.get("/available", async (req, res) => {
    try {
        const lat = Number(req.query.lat);
        const lng = Number(req.query.lng);

        // Validate coordinates
        if (
            req.query.lat === undefined ||
            req.query.lng === undefined ||
            !Number.isFinite(lat) ||
            !Number.isFinite(lng) ||
            lat < -90 ||
            lat > 90 ||
            lng < -180 ||
            lng > 180
        ) {
            return res.status(400).json({
                error: "Valid latitude and longitude are required"
            });
        }

        // Find nearby drivers within 3 km
        const nearbyDrivers = await redisClient.geoSearchWith(
            "qc:drivers",
            {
                longitude: lng,
                latitude: lat
            },
            {
                radius: 3,
                unit: "km"
            },
            ["WITHDIST"],
            "ASC"
        );

        // Check the availability of each nearby driver
        const availableDrivers = [];

        for (const driver of nearbyDrivers) {
            const statusKey = `driver:status:${driver.member}`;

            const status = await redisClient.get(statusKey);

            if (status === "AVAILABLE") {
                availableDrivers.push({
                    driverId: driver.member,
                    distance: Number(driver.distance),
                    status: status
                });
            }
        }

        res.status(200).json({
            count: availableDrivers.length,
            searchRadius: "3 km",
            drivers: availableDrivers
        });

    } catch (error) {
        console.error("Available driver search failed:", error);

        res.status(500).json({
            error: "Failed to find available drivers"
        });
    }
});


// POST /drivers/:driverId/assign
router.post("/:driverId/assign", async (req, res) => {
    try {
        const { driverId } = req.params;
        const { orderId } = req.body;

        // Validate order ID
        if (
            typeof orderId !== "string" ||
            orderId.trim() === ""
        ) {
            return res.status(400).json({
                error: "A valid orderId is required"
            });
        }

        // Check whether the driver is available
        const statusKey = `driver:status:${driverId}`;
        const status = await redisClient.get(statusKey);

        if (status !== "AVAILABLE") {
            return res.status(409).json({
                error: "Driver is not available",
                driverId: driverId
            });
        }

        // Try to reserve the driver atomically
        const assignmentKey = `driver:assignment:${driverId}`;

        const reservation = await redisClient.set(
            assignmentKey,
            orderId,
            {
                NX: true,
                EX: 300
            }
        );

        // Another order may have reserved the driver already
        if (reservation !== "OK") {
            return res.status(409).json({
                error: "Driver has already been reserved",
                driverId: driverId
            });
        }

        // Mark the driver as busy
        await redisClient.set(statusKey, "BUSY");

        res.status(200).json({
            message: "Driver reserved successfully",
            driverId: driverId,
            orderId: orderId,
            status: "BUSY",
            reservationExpiresIn: "300 seconds"
        });

    } catch (error) {
        console.error("Driver assignment failed:", error);

        res.status(500).json({
            error: "Failed to assign driver"
        });
    }
});


// ==========================================
// COMPLETE A DELIVERY
// ==========================================

router.post("/:driverId/complete/:orderId", async (req, res) => {
    const { driverId, orderId } = req.params;

    const client = await pool.connect();

    try {
        await client.query("BEGIN");

        // Complete the order assigned to this driver.
        const result = await client.query(
            `UPDATE orders
             SET dispatch_status = 'COMPLETED',
                 completed_at = CURRENT_TIMESTAMP
             WHERE order_id = $1
             AND assigned_driver_id = $2
             AND dispatch_status = 'ASSIGNED'
             RETURNING order_id`,
            [orderId, driverId]
        );

        if (result.rowCount === 0) {
            await client.query("ROLLBACK");

            return res.status(404).json({
                success: false,
                message: "No active assignment found"
            });
        }

        // Check for other active orders.
        const activeOrders = await client.query(
            `SELECT COUNT(*) AS count
             FROM orders
             WHERE assigned_driver_id = $1
             AND dispatch_status = 'ASSIGNED'`,
            [driverId]
        );

        // Preserve OFFLINE status if the driver was offline.
        const driverResult = await client.query(
            `SELECT status
             FROM drivers
             WHERE driver_id = $1
             FOR UPDATE`,
            [driverId]
        );

        if (driverResult.rowCount === 0) {
            throw new Error("Driver not found in PostgreSQL");
        }

        const currentStatus = driverResult.rows[0].status;

        let newStatus = currentStatus;

        if (currentStatus !== "OFFLINE") {
            newStatus =
                Number(activeOrders.rows[0].count) > 0
                    ? "BUSY"
                    : "AVAILABLE";
        }

        // Save the updated driver status in PostgreSQL.
        await client.query(
            `UPDATE drivers
             SET status = $1,
                 updated_at = CURRENT_TIMESTAMP
             WHERE driver_id = $2`,
            [newStatus, driverId]
        );

        await client.query("COMMIT");

        // Synchronize Redis after PostgreSQL commits.
        await redisClient.set(
            `driver:status:${driverId}`,
            newStatus
        );

        return res.status(200).json({
            success: true,
            message: "Delivery completed successfully",
            orderId,
            driverId,
            driverStatus: newStatus
        });

    } catch (error) {
        await client.query("ROLLBACK");

        console.error("Delivery completion error:", error);

        return res.status(500).json({
            success: false,
            message: "Could not complete delivery"
        });

    } finally {
        client.release();
    }
});




module.exports = router;
