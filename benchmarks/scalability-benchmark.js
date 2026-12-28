const { performance } = require("perf_hooks");

const BASE_URL = "http://localhost:3000/r";

// Command-line configuration
const DATASET_SIZE = Number(process.argv[2] || 1000000);
const TOTAL_REQUESTS = Number(process.argv[3] || 10000);
const CONCURRENCY = Number(process.argv[4] || 50);
const WORKLOAD = process.argv[5] || "uniform";
const WARMUP_REQUESTS = Number(process.argv[6] || 2000);

const SEED = 42;

if (
    !Number.isInteger(DATASET_SIZE) ||
    DATASET_SIZE < 1 ||
    DATASET_SIZE > 1000000 ||
    !Number.isInteger(TOTAL_REQUESTS) ||
    TOTAL_REQUESTS < 1 ||
    !Number.isInteger(CONCURRENCY) ||
    CONCURRENCY < 1 ||
    !Number.isInteger(WARMUP_REQUESTS) ||
    WARMUP_REQUESTS < 0 ||
    !["uniform", "hot", "viral"].includes(WORKLOAD)
) {
    console.error("Invalid benchmark configuration.");
    process.exit(1);
}

// Seeded random generator
function createRandom(seed) {
    let state = seed >>> 0;

    return function () {
        state = (
            Math.imul(1664525, state) + 1013904223
        ) >>> 0;

        return state / 4294967296;
    };
}

function generateWorkload(count, seed) {
    const random = createRandom(seed);
    const codes = [];

    const hotSize = Math.max(
        1,
        Math.floor(DATASET_SIZE * 0.01)
    );

    for (let i = 0; i < count; i++) {
        let id;

        if (WORKLOAD === "viral") {

            // Every request targets the same URL
            id = 1;

        } else if (
            WORKLOAD === "hot" &&
            hotSize < DATASET_SIZE
        ) {

            // 80% of requests target 1% of URLs
            if (random() < 0.8) {
                id = Math.floor(random() * hotSize) + 1;
            } else {
                id = hotSize + 1 + Math.floor(
                    random() * (DATASET_SIZE - hotSize)
                );
            }

        } else {

            // Uniform distribution
            id = Math.floor(
                random() * DATASET_SIZE
            ) + 1;
        }

        const shortCode =
            "bench" + String(id).padStart(7, "0");

        codes.push(shortCode);
    }

    return codes;
}

async function sendRequest(shortCode) {
    const start = performance.now();

    try {
        const response = await fetch(
            `${BASE_URL}/${shortCode}`,
            {
                redirect: "manual",
                signal: AbortSignal.timeout(10000)
            }
        );

        const latency = performance.now() - start;

        const timing =
            response.headers.get("server-timing");

        const dbMatch =
            timing?.match(/db;dur=([\d.]+)/);

        const redisMatch =
            timing?.match(/redis;dur=([\d.]+)/);

        const cacheMatch =
            timing?.match(
                /cache;desc="(HIT|MISS|COALESCED|DISABLED)"/
            );

        const dbReadMatch =
            timing?.match(/dbread;desc="([01])"/);

        // Consume response body to release connection
        await response.arrayBuffer();

        return {
            latency,

            dbQueryMs: dbMatch
                ? Number(dbMatch[1])
                : null,

            redisQueryMs: redisMatch
                ? Number(redisMatch[1])
                : null,

            cacheStatus: cacheMatch
                ? cacheMatch[1]
                : "UNKNOWN",

            dbRead: dbReadMatch
                ? Number(dbReadMatch[1])
                : null,

            success: response.status === 302,
            status: response.status
        };

    } catch (error) {
        return {
            latency: performance.now() - start,
            dbQueryMs: null,
            redisQueryMs: null,
            cacheStatus: "UNKNOWN",
            dbRead: null,
            success: false,
            status: "ERROR"
        };
    }
}

async function runBatch(codes) {
    const results = [];
    let nextIndex = 0;

    const start = performance.now();

    const workers = Array.from(
        { length: CONCURRENCY },
        async () => {
            while (true) {
                const current = nextIndex++;

                if (current >= codes.length) break;

                const result = await sendRequest(
                    codes[current]
                );

                results.push(result);
            }
        }
    );

    await Promise.all(workers);

    return {
        results,
        duration: (performance.now() - start) / 1000
    };
}

function average(values) {
    if (!values.length) return null;

    return values.reduce(
        (sum, value) => sum + value, 0
    ) / values.length;
}

function percentile(values, p) {
    if (!values.length) return null;

    const sorted = [...values].sort(
        (a, b) => a - b
    );

    const index = Math.ceil(
        p * sorted.length
    ) - 1;

    return sorted[Math.max(0, index)];
}

function format(value, suffix = "") {
    return value === null
        ? "N/A"
        : value.toFixed(2) + suffix;
}

function countDatabaseReads(results) {
    return results.reduce(
        (sum, result) => sum + (result.dbRead ?? 0),
        0
    );
}

async function main() {
    console.log("\n--- Benchmark Configuration ---");

    console.log(`Dataset range: ${DATASET_SIZE}`);
    console.log(`Requests: ${TOTAL_REQUESTS}`);
    console.log(`Concurrency: ${CONCURRENCY}`);
    console.log(`Workload: ${WORKLOAD}`);
    console.log(`Warmup requests: ${WARMUP_REQUESTS}`);
    console.log(`Random seed: ${SEED}`);

    // Health check
    try {
        const health = await fetch(
            "http://localhost:3000/health"
        );

        if (!health.ok) {
            throw new Error("Health check failed");
        }

        await health.arrayBuffer();

    } catch (error) {
        console.error("Server is not reachable.");
        process.exit(1);
    }

    // Generate deterministic workloads
    const warmupCodes = generateWorkload(
        WARMUP_REQUESTS,
        SEED
    );

    const benchmarkCodes = generateWorkload(
        TOTAL_REQUESTS,
        SEED + 1
    );

    console.log(
        `Distinct measured URLs: ${
            new Set(benchmarkCodes).size
        }`
    );

    // Warmup
    if (WARMUP_REQUESTS > 0) {
        console.log("\nWarming up...");

        const warmup = await runBatch(warmupCodes);

        console.log(
            `Warmup successful: ${
                warmup.results.filter(r => r.success).length
            }`
        );

        console.log(
            `Warmup cache hits: ${
                warmup.results.filter(
                    r => r.cacheStatus === "HIT"
                ).length
            }`
        );

        console.log(
            `Warmup coalesced requests: ${
                warmup.results.filter(
                    r => r.cacheStatus === "COALESCED"
                ).length
            }`
        );

        console.log(
            `Warmup observed DB reads: ${
                countDatabaseReads(warmup.results)
            }`
        );
    }

    // Measured benchmark
    console.log("\nRunning benchmark...");

    const { results, duration } =
        await runBatch(benchmarkCodes);

    const successfulResults = results.filter(
        r => r.success
    );

    const successful = successfulResults.length;
    const failed = results.length - successful;

    const latencies = successfulResults.map(
        r => r.latency
    );

    // Cache metrics
    const cacheHits = successfulResults.filter(
        r => r.cacheStatus === "HIT"
    ).length;

    const cacheMisses = successfulResults.filter(
        r => r.cacheStatus === "MISS"
    ).length;

    const coalescedRequests = successfulResults.filter(
        r => r.cacheStatus === "COALESCED"
    ).length;

    const cacheDisabledRequests = successfulResults.filter(
        r => r.cacheStatus === "DISABLED"
    ).length;

    const unknown = successfulResults.filter(
        r => r.cacheStatus === "UNKNOWN"
    ).length;

    // Database metrics based on explicit dbRead header
    const observedDbReads = countDatabaseReads(results);

    const unknownDbReads = results.filter(
        r => r.dbRead === null
    ).length;

    const dbLatencies = results
        .filter(
            r => r.dbRead === 1 &&
                 r.dbQueryMs !== null
        )
        .map(r => r.dbQueryMs);

    const redisLatencies = successfulResults
        .map(r => r.redisQueryMs)
        .filter(value => value !== null);

    const cacheEnabled =
        redisLatencies.length > 0 ||
        cacheHits > 0 ||
        cacheMisses > 0 ||
        coalescedRequests > 0;

    const knownCacheRequests =
        cacheHits + cacheMisses + coalescedRequests;

    const hitRatio =
        cacheEnabled && knownCacheRequests > 0
            ? cacheHits / knownCacheRequests * 100
            : null;

    const coalescingRatio =
        cacheEnabled && knownCacheRequests > 0
            ? coalescedRequests / knownCacheRequests * 100
            : null;

    const dbAvoidanceRatio =
        cacheEnabled && knownCacheRequests > 0
            ? (
                (cacheHits + coalescedRequests) /
                knownCacheRequests
            ) * 100
            : null;

    const throughput = results.length / duration;

    const successfulThroughput =
        successful / duration;

    const failureRate =
        failed / results.length * 100;

    const statusCounts = {};

    for (const result of results) {
        statusCounts[result.status] =
            (statusCounts[result.status] || 0) + 1;
    }

    // Print results
    console.log("\n--- Scalability Benchmark Results ---");

    console.log(
        `Cache mode: ${
            cacheEnabled
                ? "ENABLED"
                : cacheDisabledRequests > 0
                    ? "DISABLED"
                    : "UNOBSERVED"
        }`
    );

    console.log(`Requests: ${results.length}`);
    console.log(`Successful: ${successful}`);
    console.log(`Failed: ${failed}`);
    console.log(`Failure rate: ${format(failureRate, "%")}`);

    console.log("\n--- HTTP Performance ---");

    console.log(
        `Average latency: ${format(average(latencies), " ms")}`
    );

    console.log(
        `P50 latency: ${format(percentile(latencies, 0.50), " ms")}`
    );

    console.log(
        `P95 latency: ${format(percentile(latencies, 0.95), " ms")}`
    );

    console.log(
        `P99 latency: ${format(percentile(latencies, 0.99), " ms")}`
    );

    console.log(
        `Throughput: ${format(throughput, " req/s")}`
    );

    console.log(
        `Successful throughput: ${format(successfulThroughput, " req/s")}`
    );

    console.log(
        `Duration: ${format(duration, " seconds")}`
    );

    console.log("\n--- Cache Performance ---");

    console.log(
        `Cache hits: ${cacheEnabled ? cacheHits : "N/A"}`
    );

    console.log(
        `Cache misses (DB fetches): ${
            cacheEnabled ? cacheMisses : "N/A"
        }`
    );

    console.log(
        `Coalesced requests: ${
            cacheEnabled ? coalescedRequests : "N/A"
        }`
    );

    console.log(
        `Unknown cache status: ${unknown}`
    );

    console.log(
        `Cache hit ratio: ${format(hitRatio, "%")}`
    );

    console.log(
        `Coalescing ratio: ${format(coalescingRatio, "%")}`
    );

    console.log(
        `Requests served without DB reads: ${
            format(dbAvoidanceRatio, "%")
        }`
    );

    console.log(
        `Average Redis lookup latency: ${
            format(average(redisLatencies), " ms")
        }`
    );

    console.log(
        `P95 Redis lookup latency: ${
            format(percentile(redisLatencies, 0.95), " ms")
        }`
    );

    console.log("\n--- Database Performance ---");

    console.log(
        `Observed PostgreSQL reads: ${observedDbReads}`
    );

    console.log(
        `Requests with unknown DB read count: ${unknownDbReads}`
    );

    console.log(
        `Average DB call latency: ${
            format(average(dbLatencies), " ms")
        }`
    );

    console.log(
        `P95 DB call latency: ${
            format(percentile(dbLatencies, 0.95), " ms")
        }`
    );

    console.log(
        `Observed PostgreSQL reads/sec: ${
            format(observedDbReads / duration)
        }`
    );

    console.log("\n--- Response Status Distribution ---");

    console.log(statusCounts);

    if (unknownDbReads > 0) {
        console.warn(
            "\nWarning: Some responses lacked DB read instrumentation."
        );
    }

    console.log("\nBenchmark completed.");
}

main().catch(error => {
    console.error("Benchmark failed:", error.message);
    process.exit(1);
});