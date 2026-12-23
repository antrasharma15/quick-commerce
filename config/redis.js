const redis = require("redis");

const redisClient = redis.createClient({
    url: "redis://localhost:6379"
});

redisClient.on("error", (err) => {
    console.error("Redis connection error:", err);
});

async function connectRedis() {
    await redisClient.connect();
    console.log("Connected to Redis successfully");
}

module.exports = {
    redisClient,
    connectRedis
};