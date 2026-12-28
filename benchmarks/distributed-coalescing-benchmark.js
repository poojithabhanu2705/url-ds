require("dotenv").config();

const { performance } = require("node:perf_hooks");
const assert = require("node:assert/strict");

const {
    redisClient,
    connectRedis
} = require("../src/config/redis");

const PORTS = [3001, 3002, 3003, 3004];

const SHORT_CODE = "bench0000001";
const REQUESTS = 100;
const ROUNDS = 20;

const MODE = process.argv[2] || "local";

const sleep = ms =>
    new Promise(resolve => setTimeout(resolve, ms));

function percentile(values, p) {
    const sorted = [...values].sort((a, b) => a - b);

    return sorted[
        Math.max(0, Math.ceil(p * sorted.length) - 1)
    ];
}

async function redirect(port) {
    const start = performance.now();

    const response = await fetch(
        `http://localhost:${port}/r/${SHORT_CODE}`,
        {
            redirect: "manual",
            signal: AbortSignal.timeout(10000)
        }
    );

    const timing =
        response.headers.get("server-timing") || "";

    const latency = performance.now() - start;

    await response.arrayBuffer();

    assert.equal(response.status, 302);

    return {
        latency,
        timing,
        port
    };
}

async function main() {
    await connectRedis();

    console.log(`Mode: ${MODE}`);

    for (const port of PORTS) {
        const response = await fetch(
            `http://localhost:${port}/health`
        );

        assert.equal(response.status, 200);

        console.log(await response.json());
    }

    // Warm up all four instances and connections.
    await Promise.all(
        PORTS.flatMap(port =>
            Array.from(
                { length: 25 },
                () => redirect(port)
            )
        )
    );

    const sample = await redirect(PORTS[0]);

    console.log(
        "Sample Server-Timing:",
        sample.timing
    );

    const allResults = [];

    for (let round = 1; round <= ROUNDS; round++) {

        // Ensure every burst starts with a cold cache.
        await redisClient.del(`url:${SHORT_CODE}`);

        const start = performance.now();

        const results = await Promise.all(
            Array.from(
                { length: REQUESTS },
                (_, i) => redirect(
                    PORTS[i % PORTS.length]
                )
            )
        );

        const duration = performance.now() - start;

        allResults.push(...results);

        console.log({
            round,
            successful: results.length,
            durationMs: duration.toFixed(2),
            timingSamples: [
                ...new Set(
                    results.map(r => r.timing)
                )
            ].slice(0, 4)
        });

        await sleep(200);
    }

    const latencies =
        allResults.map(r => r.latency);

    const timingCounts = {};

    for (const result of allResults) {
        const timing = result.timing;

        const cacheMatch = timing.match(
            /cache[^,]*desc="?([A-Z_]+)"?/i
        );

        const dbReadMatch = timing.match(
            /dbread[^,]*desc="?([a-z0-9]+)"?/i
        );

        const cache = cacheMatch?.[1] || "UNKNOWN";
        const dbRead = dbReadMatch?.[1] || "UNKNOWN";

        const key = `${cache} | dbRead=${dbRead}`;

        timingCounts[key] =
            (timingCounts[key] || 0) + 1;
    }

    console.log("\n--- Benchmark Summary ---");

    console.log({
        mode: MODE,
        instances: PORTS.length,
        rounds: ROUNDS,
        successfulRequests: allResults.length,
        averageLatencyMs: (
            latencies.reduce((a, b) => a + b, 0) /
            latencies.length
        ).toFixed(2),
        p50Ms: percentile(latencies, 0.50).toFixed(2),
        p95Ms: percentile(latencies, 0.95).toFixed(2),
        p99Ms: percentile(latencies, 0.99).toFixed(2)
    });

    console.table(timingCounts);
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
