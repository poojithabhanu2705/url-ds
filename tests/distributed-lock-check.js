require("dotenv").config();

const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

const {
    redisClient,
    connectRedis
} = require("../src/config/redis");

const {
    acquireLock,
    releaseLock
} = require("../src/services/distributedLockService");

async function main() {
    await connectRedis();

    const shortCode = `test-${randomUUID()}`;
    const key = `lock:url:${shortCode}`;

    try {
        // Backend A acquires the lock.
        const lockA = await acquireLock(shortCode);

        assert.equal(lockA.status, "ACQUIRED");

        console.log("PASS: Backend A acquired lock");

        // Another backend cannot acquire it.
        const busy = await acquireLock(shortCode);

        assert.equal(busy.status, "BUSY");

        console.log("PASS: Concurrent acquisition rejected");

        // Simulate expiration of A's lock.
        await redisClient.del(key);

        // Backend B acquires the lock.
        const lockB = await acquireLock(shortCode);

        assert.equal(lockB.status, "ACQUIRED");

        assert.notEqual(lockA.token, lockB.token);

        console.log("PASS: Backend B acquired new lock");

        // Stale backend A attempts release.
        const staleRelease = await releaseLock(lockA);

        assert.equal(staleRelease, false);

        console.log("PASS: Stale owner release rejected");

        // Verify B still owns the lock.
        const currentToken = await redisClient.get(key);

        assert.equal(currentToken, lockB.token);

        console.log("PASS: Backend B retains ownership");

        // Legitimate owner releases the lock.
        const validRelease = await releaseLock(lockB);

        assert.equal(validRelease, true);

        assert.equal(await redisClient.get(key), null);

        console.log("PASS: Valid owner released lock");

        console.log("\nAll 6 checks passed.");

    } finally {
        await redisClient.del(key);
    }
}

main()
    .catch(error => {
        console.error(error);
        process.exitCode = 1;
    })
    .finally(async () => {
        if (redisClient.isOpen) {
            await redisClient.close();
        }
    });
