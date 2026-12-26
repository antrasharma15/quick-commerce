
const express = require("express");
const router = express.Router();

const { redisClient } = require("../config/redis");
const { pool } = require("../config/db");

// GET products by store ID
router.get("/:storeId", async (req, res) => {
    try {
        const { storeId } = req.params;

        const cacheKey = `products:${storeId}`;

        // Check Redis cache
        const cachedProducts = await redisClient.get(cacheKey);

        if (cachedProducts) {
            console.log("Cache HIT");

            return res.status(200).json({
                source: "Redis Cache",
                products: JSON.parse(cachedProducts)
            });
        }

        console.log("Cache MISS");

        // Fetch products from PostgreSQL
        const result = await pool.query(
            "SELECT * FROM products WHERE store_id = $1",
            [storeId]
        );

        const products = result.rows;

        // Store products in Redis for 5 minutes
        await redisClient.set(cacheKey, JSON.stringify(products), {
            EX: 300
        });

        res.status(200).json({
            source: "PostgreSQL",
            products: products
        });

    } catch (error) {
        console.error("Error fetching products:", error);

        res.status(500).json({
            error: "Internal Server Error"
        });
    }
});

module.exports = router;
