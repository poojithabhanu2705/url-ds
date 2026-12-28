const assert = require("node:assert/strict");

const {
    performance
} = require("node:perf_hooks");

const {
    randomUUID
} = require("node:crypto");

const {
    getShardIndex
} = require("../src/utils/shardRouter");

const MODE = process.argv[2];

if (!["sharded", "unsharded"].includes(MODE)) {
    console.error(
        "Usage: node benchmarks/sharding-benchmark.js sharded|unsharded"
    );

    process.exit(1);
}

const BASE_URL = "http://localhost:8080";

const REQUESTS = 10000;
const WARMUP_REQUESTS = 1000;

const CONCURRENCY_LEVELS = [50, 100, 200];

const REPETITIONS = 3;

const DATASET_SIZE = 1000000;

const RUN_ID = randomUUID();

const results = [];


// ========================================
// STATISTICS
// ========================================

function percentile(values, p) {
    if (!values.length) return 0;

    const sorted = [...values].sort((a, b) => a - b);

    const index = Math.max(
        0,
        Math.ceil(sorted.length * p / 100) - 1
    );

    return sorted[index];
}

function average(values) {
    if (!values.length) return 0;

    return values.reduce(
        (sum, value) => sum + value,
        0
    ) / values.length;
}

function median(values) {
    const sorted = [...values].sort((a, b) => a - b);

    const mid = Math.floor(sorted.length / 2);

    if (sorted.length % 2) {
        return sorted[mid];
    }

    return (sorted[mid - 1] + sorted[mid]) / 2;
}

function round(value) {
    return Number(value.toFixed(2));
}


// ========================================
// DETERMINISTIC WORKLOAD
// ========================================

function getBenchmarkCode(index, seed) {
    const number =
        ((index * 7919 + seed * 104729) %
            DATASET_SIZE) + 1;

    return "bench" +
        String(number).padStart(7, "0");
}

function getMetric(response, name) {
    const header =
        response.headers.get("server-timing") || "";

    const pattern = new RegExp(
        `(?:^|,\\s*)${name};desc="([^"]+)"`
    );

    return header.match(pattern)?.[1] ?? null;
}


// ========================================
// SINGLE REQUEST
// ========================================

async function executeRequest(index, seed, label) {
    const isWrite = index % 10 === 0;

    const type = isWrite ? "WRITE" : "READ";

    const start = performance.now();

    try {
        let response;
        let expectedShard;
        let shortCode = null;

        if (isWrite) {
            const originalUrl =
                `https://example.com/sharding-benchmark/` +
                `${MODE}/${RUN_ID}/${label}/${index}`;

            response = await fetch(
                `${BASE_URL}/urls`,
                {
                    method: "POST",

                    headers: {
                        "Content-Type": "application/json"
                    },

                    body: JSON.stringify({
                        originalUrl
                    }),

                    signal: AbortSignal.timeout(15000)
                }
            );

            if (response.status !== 201) {
                await response.arrayBuffer();

                throw new Error(
                    `Write HTTP ${response.status}`
                );
            }

            const body = await response.json();

            shortCode = body.shortCode;

            assert.ok(
                typeof shortCode === "string" &&
                shortCode.startsWith("sf_")
            );

            assert.equal(
                body.originalUrl,
                originalUrl
            );

            expectedShard =
                MODE === "sharded"
                    ? getShardIndex(shortCode)
                    : 0;

            assert.equal(
                getMetric(response, "dbwrite"),
                "1"
            );

        } else {
            shortCode = getBenchmarkCode(index, seed);

            expectedShard =
                MODE === "sharded"
                    ? getShardIndex(shortCode)
                    : 0;

            response = await fetch(
                `${BASE_URL}/r/${shortCode}`,
                {
                    redirect: "manual",

                    signal: AbortSignal.timeout(15000)
                }
            );

            await response.arrayBuffer();

            if (response.status !== 302) {
                throw new Error(
                    `Read HTTP ${response.status}`
                );
            }

            assert.equal(
                getMetric(response, "cache"),
                "DISABLED"
            );

            assert.equal(
                getMetric(response, "dbread"),
                "1"
            );

            assert.equal(
                getMetric(response, "primaryreads"),
                "1"
            );

            assert.equal(
                getMetric(response, "replicareads"),
                "0"
            );

            assert.ok(
                response.headers.get("location")
            );
        }

        const shardHeader =
            response.headers.get("x-shard-id");

        assert.notEqual(shardHeader, null);

        const actualShard = Number(shardHeader);

        assert.equal(
            actualShard,
            expectedShard,
            "Shard routing mismatch"
        );

        assert.equal(
            getMetric(response, "shard"),
            String(expectedShard)
        );

        assert.equal(
            getMetric(response, "dbsource"),
            "PRIMARY"
        );

        return {
            success: true,
            type,
            shard: actualShard,
            shortCode,
            latency: performance.now() - start
        };

    } catch (error) {
        return {
            success: false,
            type,
            latency: performance.now() - start,
            error: error.message
        };
    }
}


// ========================================
// CONCURRENT WORKLOAD
// ========================================

async function runWorkload(
    total,
    concurrency,
    seed,
    label
) {
    let nextIndex = 0;

    const responses = [];

    const startedAt = performance.now();

    async function worker() {
        while (true) {
            const index = nextIndex++;

            if (index >= total) break;

            const result = await executeRequest(
                index,
                seed,
                label
            );

            responses.push(result);
        }
    }

    await Promise.all(
        Array.from(
            { length: concurrency },
            () => worker()
        )
    );

    const duration =
        (performance.now() - startedAt) / 1000;

    return {
        responses,
        duration
    };
}


// ========================================
// ANALYZE RESULTS
// ========================================

function analyze(workload, concurrency, repetition) {
    const { responses, duration } = workload;

    const successful = responses.filter(
        response => response.success
    );

    const failed = responses.filter(
        response => !response.success
    );

    const reads = successful.filter(
        response => response.type === "READ"
    );

    const writes = successful.filter(
        response => response.type === "WRITE"
    );

    const readLatencies = reads.map(
        response => response.latency
    );

    const writeLatencies = writes.map(
        response => response.latency
    );

    const allLatencies = successful.map(
        response => response.latency
    );

    const uniqueCodes = new Set(
        writes.map(response => response.shortCode)
    );

    const duplicates =
        writes.length - uniqueCodes.size;

    const shardReads = [0, 0, 0];
    const shardWrites = [0, 0, 0];

    for (const response of reads) {
        shardReads[response.shard]++;
    }

    for (const response of writes) {
        shardWrites[response.shard]++;
    }

    const errors = {};

    for (const response of failed) {
        errors[response.error] =
            (errors[response.error] || 0) + 1;
    }

    return {
        mode: MODE,
        concurrency,
        repetition,

        requests: responses.length,
        successful: successful.length,
        failed: failed.length,

        successRate: round(
            successful.length / responses.length * 100
        ),

        duration: round(duration),

        throughput: round(
            successful.length / duration
        ),

        avg: round(average(allLatencies)),
        p50: round(percentile(allLatencies, 50)),
        p95: round(percentile(allLatencies, 95)),
        p99: round(percentile(allLatencies, 99)),

        readAvg: round(average(readLatencies)),
        readP50: round(percentile(readLatencies, 50)),
        readP95: round(percentile(readLatencies, 95)),
        readP99: round(percentile(readLatencies, 99)),

        writeAvg: round(average(writeLatencies)),
        writeP50: round(percentile(writeLatencies, 50)),
        writeP95: round(percentile(writeLatencies, 95)),
        writeP99: round(percentile(writeLatencies, 99)),

        readCount: reads.length,
        writeCount: writes.length,

        shardReads,
        shardWrites,

        duplicates,
        errors,

        valid:
            responses.length === REQUESTS &&
            failed.length === 0 &&
            duplicates === 0 &&
            reads.length === REQUESTS * 0.9 &&
            writes.length === REQUESTS * 0.1
    };
}


// ========================================
// DISPLAY INDIVIDUAL RUN
// ========================================

function printRun(result) {
    console.log(
        `\n--- ${MODE.toUpperCase()}` +
        ` | C=${result.concurrency}` +
        ` | Run ${result.repetition} ---`
    );

    console.log("Successful:", result.successful);
    console.log("Failed:", result.failed);
    console.log("Duration:", result.duration, "s");

    console.log(
        "Throughput:",
        result.throughput,
        "requests/sec"
    );

    console.table([
        {
            operation: "READ",
            count: result.readCount,
            avg: result.readAvg,
            p50: result.readP50,
            p95: result.readP95,
            p99: result.readP99
        },
        {
            operation: "WRITE",
            count: result.writeCount,
            avg: result.writeAvg,
            p50: result.writeP50,
            p95: result.writeP95,
            p99: result.writeP99
        }
    ]);

    console.table(
        result.shardReads.map((reads, shard) => ({
            shard,
            reads,
            writes: result.shardWrites[shard],
            total: reads + result.shardWrites[shard]
        }))
    );

    console.log(
        "Duplicate short codes:",
        result.duplicates
    );

    console.log(
        "Run valid:",
        result.valid
    );

    if (result.failed) {
        console.log("Errors:", result.errors);
    }
}


// ========================================
// MAIN
// ========================================

async function main() {
    console.log("Benchmark mode:", MODE);
    console.log("Benchmark run ID:", RUN_ID);

    const health = await fetch(
        `${BASE_URL}/health`,
        {
            signal: AbortSignal.timeout(5000)
        }
    );

    assert.equal(health.status, 200);

    await health.arrayBuffer();

    // Validate configuration before the full benchmark.
    const preflight = await runWorkload(
        30,
        5,
        1,
        "preflight"
    );

    const preflightFailures =
        preflight.responses.filter(
            response => !response.success
        );

    if (preflightFailures.length) {
        console.table(preflightFailures);

        throw new Error("Preflight checks failed");
    }

    console.log("Preflight checks passed.");

    for (const concurrency of CONCURRENCY_LEVELS) {
        console.log(
            `\nWarming up at concurrency ${concurrency}...`
        );

        const warmup = await runWorkload(
            WARMUP_REQUESTS,
            concurrency,
            concurrency,
            `warmup-${concurrency}`
        );

        const warmupFailures =
            warmup.responses.filter(
                response => !response.success
            );

        if (warmupFailures.length) {
            console.table(
                warmupFailures.slice(0, 10)
            );

            throw new Error("Warmup failed");
        }

        for (
            let repetition = 1;
            repetition <= REPETITIONS;
            repetition++
        ) {
            const seed =
                concurrency * 10 + repetition;

            const workload = await runWorkload(
                REQUESTS,
                concurrency,
                seed,
                `c${concurrency}-r${repetition}`
            );

            const result = analyze(
                workload,
                concurrency,
                repetition
            );

            results.push(result);

            printRun(result);
        }
    }

    // ========================================
    // FINAL MEDIAN SUMMARY
    // ========================================

    console.log("\n--- FINAL MEDIAN SUMMARY ---");

    const summary = [];

    for (const concurrency of CONCURRENCY_LEVELS) {
        const validRuns = results.filter(
            result =>
                result.concurrency === concurrency &&
                result.valid
        );

        if (!validRuns.length) {
            console.log(
                `No valid runs at C=${concurrency}`
            );

            continue;
        }

        const metric = name => round(
            median(
                validRuns.map(result => result[name])
            )
        );

        summary.push({
            mode: MODE,
            concurrency,
            validRuns: validRuns.length,

            throughput: metric("throughput"),

            avg: metric("avg"),
            p50: metric("p50"),
            p95: metric("p95"),
            p99: metric("p99"),

            readAvg: metric("readAvg"),
            readP50: metric("readP50"),
            readP95: metric("readP95"),
            readP99: metric("readP99"),

            writeAvg: metric("writeAvg"),
            writeP50: metric("writeP50"),
            writeP95: metric("writeP95"),
            writeP99: metric("writeP99")
        });
    }

    console.table(summary);

    // ========================================
    // AGGREGATE RESULTS
    // ========================================

    const totalRequests = results.reduce(
        (sum, result) => sum + result.requests,
        0
    );

    const totalSuccessful = results.reduce(
        (sum, result) => sum + result.successful,
        0
    );

    const totalFailed = results.reduce(
        (sum, result) => sum + result.failed,
        0
    );

    const totalDuplicates = results.reduce(
        (sum, result) => sum + result.duplicates,
        0
    );

    const totalShardReads = [0, 0, 0];
    const totalShardWrites = [0, 0, 0];

    for (const result of results) {
        for (let shard = 0; shard < 3; shard++) {
            totalShardReads[shard] +=
                result.shardReads[shard];

            totalShardWrites[shard] +=
                result.shardWrites[shard];
        }
    }

    console.log("\n--- AGGREGATE SHARD DISTRIBUTION ---");

    console.table(
        totalShardReads.map((reads, shard) => ({
            shard,
            reads,
            writes: totalShardWrites[shard],
            total: reads + totalShardWrites[shard]
        }))
    );

    console.log("\n--- BENCHMARK TOTALS ---");

    console.log("Mode:", MODE);
    console.log("Measured requests:", totalRequests);
    console.log("Successful:", totalSuccessful);
    console.log("Failed:", totalFailed);

    console.log(
        "Duplicate short codes within runs:",
        totalDuplicates
    );

    console.log(
        "Valid runs:",
        results.filter(result => result.valid).length +
        "/" + results.length
    );

    console.log(
        "Success rate:",
        (totalSuccessful / totalRequests * 100)
            .toFixed(5) + "%"
    );

    console.log("Benchmark run ID:", RUN_ID);

    if (results.some(result => !result.valid)) {
        process.exitCode = 1;
    }
}

main().catch(error => {
    console.error("Benchmark failed:", error);

    process.exitCode = 1;
});
