const { redisClient } = require("../config/redis");

const CACHE_TTL = 300; // 5 minutes

async function getCachedUrl(shortCode) {
    const key = `url:${shortCode}`;

    try {
        const cachedData = await redisClient.get(key);

        if (!cachedData) {
            return null;
        }

        return JSON.parse(cachedData);

    } catch (error) {
        console.error("Redis GET error:", error.message);
        return null;
    }
}

async function setCachedUrl(shortCode, urlData, ttl = CACHE_TTL) {
    const key = `url:${shortCode}`;

    try {
        await redisClient.set(
            key,
            JSON.stringify(urlData),
            { EX: ttl }
        );
    } catch (error) {
        console.error("Redis SET error:", error.message);
    }
}

async function invalidateCachedUrl(shortCode) {
    const key = `url:${shortCode}`;

    try {
        await redisClient.del(key);
    } catch (error) {
        console.error("Redis DELETE error:", error.message);
    }
}

module.exports = {
    getCachedUrl,
    setCachedUrl,
    invalidateCachedUrl
};