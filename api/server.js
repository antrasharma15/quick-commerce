
const express = require("express");

const { connectRedis } = require("../config/redis");
const { testDatabaseConnection } = require("../config/db");
const { connectRabbitMQ, publishOrder } = require("../config/rabbitmq");

const productRoutes = require("./productRoutes");
const storeRoutes = require("./storeRoutes");
const driverRoutes = require("./driverRoutes");

// app.use("/stores", storeRoutes);

const app = express();
const PORT = 3001;

// Middleware
app.use(express.json());

// Product routes
app.use("/products", productRoutes);
app.use("/stores", storeRoutes);
app.use("/drivers", driverRoutes);


// Health check endpoint
app.get("/health", (req, res) => {
    res.status(200).json({
        status: "OK",
        message: "Quick Commerce API is running"
    });
});

// Test order publishing endpoint
app.post("/test-order", (req, res) => {
    try {
        const order = {
            orderId: "ORD_DISPATCH_002",
            userId: "USER101",
            storeId: "store101",
            product: "Milk",
            quantity: 2,
            status: "PENDING",
            deliveryLat: 12.9716,
            deliveryLng: 77.5946
        };

        publishOrder(order);

        res.status(202).json({
            message: "Order sent to RabbitMQ successfully",
            order: order
        });

    } catch (error) {
        console.error("Order publishing failed:", error);

        res.status(500).json({
            error: "Failed to publish order"
        });
    }
});

// Start the server
async function startServer() {
    try {
        await connectRedis();
        await testDatabaseConnection();
        await connectRabbitMQ();

        app.listen(PORT, () => {
            console.log(`Server running on port ${PORT}`);
        });

    } catch (error) {
        console.error("Failed to start server:", error);
        process.exit(1);
    }
}

startServer();
