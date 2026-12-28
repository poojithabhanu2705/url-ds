require("dotenv").config({
    path: require("node:path").resolve(__dirname, "../.env")
});

process.env.SHARDING_ENABLED = "true";
process.env.READ_REPLICA_ENABLED = "false";

const assert = require("node:assert/strict");

const {
    execFileSync
} = require("node:child_process");

const {
    createClient
} = require("redis");

const {
    performance
} = require("node:perf_hooks");

const {
    connectDB,
    closeDB,
    getShardPool
} = require("../src/config/db");

const BASE_URL = "http://localhost:8080";

const redis = createClient({
    url: process.env.REDIS_URL
});

redis.on("error", error => {
    console.error("Redis:", error.message);
});

const results = [];

async function getTestUrls() {
    const urls = [];

    for (let shard = 0; shard < 3; shard++) {
        const result = await getShardPool(shard).query(`
            SELECT short_code, original_url
            FROM urls
            WHERE short_code LIKE 'bench%'
              AND expires_at IS NULL
            ORDER BY id
            LIMIT 1
        `);

        assert.equal(result.rows.length, 1);

        urls.push({
            ...result.rows[0],
            shard
        });
    }

    return urls;
}

async function checkRedirect(
    url,
    expectedStatus,
    clearCache = false,
    expectedCache = null
) {
    if (clearCache) {
        await redis.del(`url:${url.short_code}`);
    }

    const start = performance.now();

    const response = await fetch(
        `${BASE_URL}/r/${url.short_code}`,
        {
            redirect: "manual",
            signal: AbortSignal.timeout(15000)
        }
    );

    const duration = performance.now() - start;

    const timings =
        response.headers.get("server-timing") || "";

    const cacheStatus =
        timings.match(/cache;desc="([^"]+)"/)?.[1]
        ?? "NONE";

    assert.equal(
        response.status,
        expectedStatus,
        `Unexpected status for shard ${url.shard}`
    );

    if (expectedStatus === 302) {
        assert.equal(
            response.headers.get("location"),
            url.original_url
        );

        assert.equal(
            response.headers.get("x-shard-id"),
            String(url.shard)
        );
    }

    if (expectedCache !== null) {
        assert.equal(cacheStatus, expectedCache);
    }

    await response.arrayBuffer();

    results.push({
        shard: url.shard,
        expected: expectedStatus,
        actual: response.status,
        cache: cacheStatus,
        latencyMs: duration.toFixed(2),
        result: "PASS"
    });

    console.log(
        `PASS: Shard ${url.shard}` +
        ` | HTTP ${response.status}` +
        ` | Cache ${cacheStatus}` +
        ` | ${duration.toFixed(2)} ms`
    );
}

function stopShard() {
    execFileSync(
        "sudo",
        ["-n", "pg_ctlcluster", "18", "shard1", "stop"],
        { stdio: "inherit" }
    );
}

function startShard() {
    execFileSync(
        "sudo",
        ["-n", "pg_ctlcluster", "18", "shard1", "start"],
        { stdio: "inherit" }
    );
}

async function main() {
    let restoreRequired = false;

    try {
        await connectDB();
        await redis.connect();

        const urls = await getTestUrls();

        console.log("\n--- TEST URLS ---");
        console.table(urls);

        console.log("\n--- BASELINE: ALL SHARDS HEALTHY ---");

        for (const url of urls) {
            await checkRedirect(url, 302, true);
        }

        console.log("\n--- STOPPING SHARD 1 ---");

        restoreRequired = true;
        stopShard();

        console.log("\n--- CACHED URL ON FAILED SHARD ---");

        // Baseline requests populated Redis.
        await checkRedirect(
            urls[1],
            302,
            false,
            "HIT"
        );

        console.log("\n--- UNCACHED URL ON FAILED SHARD ---");

        await checkRedirect(
            urls[1],
            503,
            true
        );

        console.log("\n--- HEALTHY SHARD ISOLATION ---");

        await checkRedirect(urls[0], 302, true);
        await checkRedirect(urls[2], 302, true);

        console.log("\n--- RESTARTING SHARD 1 ---");

        startShard();
        restoreRequired = false;

        console.log("\n--- POST-RECOVERY VERIFICATION ---");

        for (const url of urls) {
            await checkRedirect(url, 302, true);
        }

        console.log("\n--- FINAL FAILURE TEST SUMMARY ---");

        console.table(results);

        console.log(
            `Checks passed: ${results.length}/10`
        );

        console.log(
            "\nShard failure isolation verified."
        );

        console.log(
            "Shard recovery succeeded without backend restart."
        );

    } finally {
        if (restoreRequired) {
            console.log(
                "Checking Shard 1 during cleanup..."
            );

            try {
                execFileSync(
                    "pg_isready",
                    ["-h", "localhost", "-p", "5434"],
                    { stdio: "ignore" }
                );
            } catch {
                try {
                    startShard();
                } catch (error) {
                    console.error(
                        "Manual shard restart required:",
                        error.message
                    );
                }
            }
        }

        if (redis.isOpen) {
            await redis.quit();
        }

        await closeDB();
    }
}

main().catch(error => {
    console.error("FAILURE TEST FAILED:", error);

    console.table(results);

    process.exitCode = 1;
});

