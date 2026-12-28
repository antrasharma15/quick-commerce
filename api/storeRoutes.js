
const express = require("express");
const router = express.Router();

const { redisClient } = require("../config/redis");

// GET /stores/nearby?lat=12.9716&lng=77.5946
router.get("/nearby", async (req, res) => {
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

        // Search stores within 3 km
        const nearbyStores = await redisClient.geoSearchWith(
            "qc:stores",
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

        // Format response
        const stores = nearbyStores.map((store) => ({
            storeId: store.member,
            distance: Number(store.distance)
        }));

        res.status(200).json({
            count: stores.length,
            searchRadius: "3 km",
            stores: stores
        });

    } catch (error) {
        console.error("Nearby store search failed:", error);

        res.status(500).json({
            error: "Failed to find nearby stores"
        });
    }
});


// POST /drivers/driver101/status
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
                error: "Invalid status. Use AVAILABLE, BUSY, or OFFLINE."
            });
        }

        const statusKey = `driver:status:${driverId}`;

        await redisClient.set(statusKey, status);

        res.status(200).json({
            message: "Driver status updated successfully",
            driverId: driverId,
            status: status
        });

    } catch (error) {
        console.error("Driver status update failed:", error);

        res.status(500).json({
            error: "Failed to update driver status"
        });
    }
});


module.exports = router;
