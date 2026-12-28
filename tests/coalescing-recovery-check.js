require("dotenv").config();

const assert = require("node:assert/strict");
const { performance } = require("node:perf_hooks");

const {
    redisClient,
    connectRedis
} = require("../src/config/redis");

const PORTS = [3001, 3002, 3003, 3004];
const SHORT_CODE = "bench0000001";
const REQUESTS = 100;

async function main() {
    await connectRedis();

    const cacheKey = `url:${SHORT_CODE}`;
    const lockKey = `lock:url:${SHORT_CODE}`;

    await redisClient.del(cacheKey);

    const lock = await redisClient.set(
        lockKey,
        "crashed-owner",
        { NX: true, PX: 5000 }
    );

    assert.equal(lock, "OK");

    console.log("Simulated abandoned lock created");

    const start = performance.now();

    const results = await Promise.all(
        Array.from({ length: REQUESTS }, async (_, i) => {

            const port = PORTS[i % PORTS.length];

            const response = await fetch(
                `http://localhost:${port}/r/${SHORT_CODE}`,
                {
                    redirect: "manual",
                    signal: AbortSignal.timeout(10000)
                }
            );

            const timing =
                response.headers.get("server-timing") || "";

            await response.arrayBuffer();

            return {
                status: response.status,
                timing,
                port
            };
        })
    );

    const duration = performance.now() - start;

    const successful = results.filter(
        r => r.status === 302
    ).length;

    const dbReads = results.filter(
        r => /dbread;desc="1"/.test(r.timing)
    ).length;

    const unknownTimings = results.filter(
        r => !/dbread;desc="[01]"/.test(r.timing)
    ).length;

    const cached = await redisClient.get(cacheKey);
    const remainingLock = await redisClient.get(lockKey);

    console.table({
        requests: REQUESTS,
        successful,
        failed: REQUESTS - successful,
        databaseReads: dbReads,
        unknownTimings,
        durationMs: duration.toFixed(2),
        cachePopulated: cached !== null,
        lockReleased: remainingLock === null
    });

    assert.equal(successful, REQUESTS);
    assert.equal(unknownTimings, 0);
    assert.equal(dbReads, 1);
    assert.notEqual(cached, null);
    assert.equal(remainingLock, null);

    console.log("\nPASS: Concurrent lock recovery");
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
