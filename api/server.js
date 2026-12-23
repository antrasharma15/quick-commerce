const express = require("express");

const { connectRedis } = require("../config/redis");
const { testDatabaseConnection } = require("../config/db");

const app = express();

const PORT = 3001;

// Health check endpoint
app.get("/health", (req, res) => {
    res.status(200).json({
        status: "OK",
        message: "Quick Commerce API is running"
    });
});

// Start the server
async function startServer() {
    try {
        await connectRedis();
        await testDatabaseConnection();

        app.listen(PORT, () => {
            console.log(`Server running on port ${PORT}`);
        });
    } catch (error) {
        console.error("Failed to start server:", error);
        process.exit(1);
    }
}

startServer();