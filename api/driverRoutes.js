
const express = require("express");
const router = express.Router();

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
    try {
        const { driverId } = req.params;
        const { status } = req.body;

        const allowedStatuses = [
            "AVAILABLE",
            "BUSY",
            "OFFLINE"
        ];

        if (!allowedStatuses.includes(status)) {
            return res.status(400).json({
                error: "Invalid driver status"
            });
        }

        const statusKey = `driver:status:${driverId}`;

        await redisClient.set(statusKey, status);

        res.status(200).json({
            message: "Driver status updated successfully",
            driverId,
            status
        });

    } catch (error) {
        console.error("Driver status update failed:", error);

        res.status(500).json({
            error: "Failed to update driver status"
        });
    }
});

module.exports = router;
