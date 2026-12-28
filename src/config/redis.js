const { createClient } = require("redis");

const redisClient = createClient({
    url: process.env.REDIS_URL,

    disableOfflineQueue: true,

    socket: {
        connectTimeout: 5000,

        reconnectStrategy: retries => {
            if (retries >= 5) {
                return new Error(
                    "Redis reconnection limit exceeded"
                );
            }

            return Math.min(retries * 200, 2000);
        }
    }
});
redisClient.on("error", (err) => {
    console.error("Redis error:", err.message);
});

async function connectRedis() {
    try {
        await redisClient.connect();
        console.log("Redis connected");

        const response = await redisClient.ping();
        console.log("Redis ping:", response);
    } catch (error) {
        console.error("Redis connection failed:", error.message);
        throw error;
    }
}

module.exports = { redisClient, connectRedis };