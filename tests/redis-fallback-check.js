require("dotenv").config();

process.env.ID_GENERATION_STRATEGY = "random";
process.env.CACHE_ENABLED = "true";
process.env.COALESCING_ENABLED = "true";
process.env.DISTRIBUTED_COALESCING_ENABLED = "true";

const assert = require("node:assert/strict");

const {
    pool,
    connectDB
} = require("../src/config/db");

const {
    redisClient,
    connectRedis
} = require("../src/config/redis");

const {
    getOriginalUrl
} = require("../src/services/urlService");

const {
    acquireLock
} = require("../src/services/distributedLockService");

async function main() {
    await connectDB();
    await connectRedis();

    // Simulate Redis unavailability in this process only.
    await redisClient.close();

    assert.equal(redisClient.isReady, false);

    console.log("PASS: Redis client unavailable");

    const lock = await acquireLock("bench0000001");

    assert.equal(lock.status, "UNAVAILABLE");

    console.log("PASS: Lock unavailability detected");

    const result = await getOriginalUrl("bench0000001");

    console.log(result);

    assert.equal(result.found, true);
    assert.equal(result.expired, false);
    assert.equal(result.dbRead, 1);
    assert.equal(result.cacheStatus, "MISS");

    assert.equal(
        result.originalUrl,
        "https://example.com/benchmark/1"
    );

    console.log("PASS: PostgreSQL fallback successful");

    // Verify local coalescing still works without Redis.
    const results = await Promise.all(
        Array.from(
            { length: 100 },
            () => getOriginalUrl("bench0000001")
        )
    );

    const dbReads = results.reduce(
        (sum, result) => sum + result.dbRead,
        0
    );

    assert.equal(
        results.every(result =>
            result.found &&
            !result.expired &&
            result.originalUrl ===
                "https://example.com/benchmark/1"
        ),
        true
    );

    console.table({
        requests: results.length,
        databaseReads: dbReads,
        coalescedRequests: results.filter(
            r => r.cacheStatus === "COALESCED"
        ).length
    });

    assert.equal(dbReads, 1);

    console.log("PASS: Local coalescing survives Redis failure");

    console.log("\nAll fallback checks passed.");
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

        await pool.end();
    });
