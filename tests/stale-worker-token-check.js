require("dotenv").config();

const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { performance } = require("node:perf_hooks");

const {
    redisClient,
    connectRedis
} = require("../src/config/redis");

const {
    WorkerIdService
} = require("../src/services/workerIdService");

async function main() {
    await connectRedis();

    const key = `test:snowflake:lease:${randomUUID()}`;

    const oldOwner = new WorkerIdService();
    const newOwner = new WorkerIdService();

    oldOwner.workerId = 3;
    oldOwner.key = key;
    oldOwner.active = true;
    oldOwner.validUntil = performance.now() + 28000;

    newOwner.workerId = 3;
    newOwner.key = key;
    newOwner.active = true;
    newOwner.validUntil = performance.now() + 28000;

    try {
        await redisClient.set(
            key,
            newOwner.token,
            { PX: 30000 }
        );

        // Test 1: Stale owner cannot renew.

        await assert.rejects(
            () => oldOwner.renew(),
            /Worker lease lost/
        );

        assert.equal(oldOwner.active, false);

        assert.equal(
            await redisClient.get(key),
            newOwner.token
        );

        console.log("PASS: Stale renewal rejected");

        // Test 2: Stale owner cannot delete.

        const released = await oldOwner.release();

        assert.equal(released, false);

        assert.equal(
            await redisClient.get(key),
            newOwner.token
        );

        console.log("PASS: Stale deletion rejected");

        // Test 3: Current owner can renew.

        await newOwner.renew();

        assert.equal(newOwner.active, true);

        const ttl = await redisClient.pTTL(key);

        assert.ok(ttl > 25000);

        console.log("PASS: Valid owner renewed lease");

        // Test 4: Current owner can release.

        assert.equal(
            await newOwner.release(),
            true
        );

        assert.equal(
            await redisClient.get(key),
            null
        );

        console.log("PASS: Valid owner released lease");

        console.log("\nAll 4 ownership tests passed.");

    } finally {
        oldOwner.invalidate();
        newOwner.invalidate();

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
