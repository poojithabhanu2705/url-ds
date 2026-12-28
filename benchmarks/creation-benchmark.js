const { performance } = require("perf_hooks");

const BASE_URL =
    process.env.BASE_URL || "http://localhost:3000";

const STRATEGY = process.argv[2];

const TOTAL_REQUESTS = 10000;
const CONCURRENCY = 50;
const WARMUP = 500;
const RUNS = 5;

if (!["random", "snowflake"].includes(STRATEGY)) {
    console.error(
        "Usage: node benchmarks/creation-benchmark.js random|snowflake"
    );
    process.exit(1);
}

function percentile(values, p) {
    const sorted = [...values].sort((a, b) => a - b);

    const index = Math.max(
        0,
        Math.ceil((p / 100) * sorted.length) - 1
    );

    return sorted[index];
}

function median(values) {
    return percentile(values, 50);
}

async function createUrl(index, batch) {
    const start = performance.now();

    try {
        const response = await fetch(`${BASE_URL}/urls`, {
            method: "POST",

            headers: {
                "Content-Type": "application/json"
            },

            body: JSON.stringify({
                originalUrl:
                    `https://example.com/creation-benchmark/${batch}/${index}`
            }),

            signal: AbortSignal.timeout(10000)
        });

        const data = await response.json();

        const duration = performance.now() - start;

        const code = data.shortCode;

        const validCode =
            typeof code === "string" &&
            (
                STRATEGY === "snowflake"
                    ? /^sf_[0-9A-Za-z]+$/.test(code)
                    : /^[0-9A-Za-z_-]{7}$/.test(code)
            );

        return {
            success: response.status === 201 && validCode,
            status: response.status,
            duration,
            shortCode: code,
            error: data.error
        };

    } catch (error) {
        return {
            success: false,
            duration: performance.now() - start,
            error: error.message
        };
    }
}

async function runWorkload(total, concurrency, batch) {
    let nextIndex = 0;

    const results = [];

    const start = performance.now();

    async function worker() {
        while (true) {
            const index = nextIndex++;

            if (index >= total) {
                return;
            }

            const result = await createUrl(index, batch);

            results.push(result);
        }
    }

    await Promise.all(
        Array.from(
            { length: concurrency },
            () => worker()
        )
    );

    return {
        results,
        duration: performance.now() - start
    };
}

async function benchmark(run) {
    const batch = `${STRATEGY}-${Date.now()}-${run}`;

    console.log(`\n========== RUN ${run} ==========`);

    console.log("Warming up...");

    const warmup = await runWorkload(
        WARMUP,
        CONCURRENCY,
        `${batch}-warmup`
    );

    const warmupFailures = warmup.results.filter(
        r => !r.success
    );

    if (warmupFailures.length > 0) {
        console.log("Failed warmup requests:", warmupFailures.length);

        console.log(
            "Sample failures:",
            warmupFailures.slice(0, 5)
        );

        throw new Error("Warmup failed");
    }

    console.log("Running benchmark...");

    const { results, duration } = await runWorkload(
        TOTAL_REQUESTS,
        CONCURRENCY,
        batch
    );

    const successful = results.filter(r => r.success);

    const failed = results.filter(r => !r.success);

    if (successful.length === 0) {
        throw new Error("No successful requests");
    }

    const latencies = successful.map(r => r.duration);

    const codes = successful.map(r => r.shortCode);

    const duplicates = codes.length - new Set(codes).size;

    const throughput =
        successful.length / (duration / 1000);

    const average =
        latencies.reduce((sum, n) => sum + n, 0) /
        latencies.length;

    const p50 = percentile(latencies, 50);
    const p95 = percentile(latencies, 95);
    const p99 = percentile(latencies, 99);

    const averageLength =
        codes.reduce((sum, code) => sum + code.length, 0) /
        codes.length;

    console.log("Strategy:", STRATEGY);
    console.log("Requests:", TOTAL_REQUESTS);
    console.log("Successful:", successful.length);
    console.log("Failed:", failed.length);
    console.log("Duplicate returned codes:", duplicates);

    console.log(
        "Throughput:",
        throughput.toFixed(2),
        "req/sec"
    );

    console.log("Average:", average.toFixed(2), "ms");
    console.log("P50:", p50.toFixed(2), "ms");
    console.log("P95:", p95.toFixed(2), "ms");
    console.log("P99:", p99.toFixed(2), "ms");

    console.log(
        "Average code length:",
        averageLength.toFixed(2)
    );

    console.log(
        "Duration:",
        (duration / 1000).toFixed(2),
        "seconds"
    );

    if (failed.length > 0) {
        console.log("Sample failures:", failed.slice(0, 3));
    }

    return {
        throughput,
        average,
        p50,
        p95,
        p99,
        failed: failed.length,
        duplicates
    };
}

async function main() {
    const health = await fetch(`${BASE_URL}/health`);

    if (!health.ok) {
        throw new Error("Server health check failed");
    }

    const results = [];

    for (let run = 1; run <= RUNS; run++) {
        results.push(await benchmark(run));
    }

    console.log("\n========== FINAL SUMMARY ==========");
    console.log("Strategy:", STRATEGY);

    for (const metric of [
        "throughput",
        "average",
        "p50",
        "p95",
        "p99"
    ]) {
        const values = results.map(r => r[metric]);

        console.log(
            `${metric} median:`,
            median(values).toFixed(2)
        );

        console.log(
            `${metric} min/max:`,
            Math.min(...values).toFixed(2),
            "/",
            Math.max(...values).toFixed(2)
        );
    }

    console.log(
        "Total failed:",
        results.reduce((sum, r) => sum + r.failed, 0)
    );

    console.log(
        "Total duplicate returned codes:",
        results.reduce((sum, r) => sum + r.duplicates, 0)
    );
}

main().catch(error => {
    console.error(error);
    process.exitCode = 1;
});