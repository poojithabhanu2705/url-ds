const { randomUUID } = require("node:crypto");

const {
    redisClient
} = require("../config/redis");

const LOCK_TTL_MS = 5000;

const RELEASE_SCRIPT = `
    if redis.call("GET", KEYS[1]) == ARGV[1] then
        return redis.call("DEL", KEYS[1])
    end

    return 0
`;

async function acquireLock(shortCode) {
    const key = `lock:url:${shortCode}`;
    const token = randomUUID();

    if (!redisClient.isReady) {
        return {
            status: "UNAVAILABLE"
        };
    }

    try {
        const result = await redisClient.set(
            key,
            token,
            {
                NX: true,
                PX: LOCK_TTL_MS
            }
        );

        if (result === "OK") {
            return {
                status: "ACQUIRED",
                key,
                token
            };
        }

        return {
            status: "BUSY"
        };

    } catch (error) {
        console.error(
            "Lock acquisition failed:",
            error.message
        );

        return {
            status: "UNAVAILABLE"
        };
    }
}

async function releaseLock(lock) {
    if (
        !lock ||
        lock.status !== "ACQUIRED" ||
        !redisClient.isReady
    ) {
        return false;
    }

    try {
        const result = await redisClient.eval(
            RELEASE_SCRIPT,
            {
                keys: [lock.key],
                arguments: [lock.token]
            }
        );

        return Number(result) === 1;

    } catch (error) {
        console.error(
            "Lock release failed:",
            error.message
        );

        return false;
    }
}

module.exports = {
    acquireLock,
    releaseLock
};
