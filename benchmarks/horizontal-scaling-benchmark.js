const { performance } = require("node:perf_hooks");
const { randomUUID } = require("node:crypto");

const BASE_URL = "http://localhost:8080";

const REQUESTS = 10000;
const WARMUP = 1000;
const CONCURRENCIES = [50, 100, 200];
const RUNS = 3;

const EXPECTED_INSTANCES = Number(process.argv[2]);

if (![1, 2, 4].includes(EXPECTED_INSTANCES)) {
    console.error("Usage: node script.js <1|2|4>");
    process.exit(1);
}

const RUN_ID = randomUUID();

function percentile(sorted, p) {
    const index = Math.ceil(p * sorted.length) - 1;
    return sorted[Math.max(0, index)];
}

function median(values) {
    const sorted = [...values].sort((a, b) => a - b);
    return percentile(sorted, 0.5);
}

function round(value) {
    return Number(value.toFixed(2));
}

async function sendRequest(mode, index) {
    if (mode === "redirect") {
        const code = "bench" +
            String(index % 100 + 1).padStart(7, "0");

        return fetch(`${BASE_URL}/r/${code}`, {
            redirect: "manual",
            signal: AbortSignal.timeout(10000)
        });
    }

    return fetch(`${BASE_URL}/urls`, {
        method: "POST",
        headers: {
            "Content-Type": "application/json"
        },
        body: JSON.stringify({
            originalUrl:
                `https://example.com/scaling-benchmark/${RUN_ID}/${index}`
        }),
        signal: AbortSignal.timeout(10000)
    });
}

async function benchmark(mode, total, concurrency) {
    let nextIndex = 0;
    let successful = 0;
    let failed = 0;
    let cacheHits = 0;
    let dbReads = 0;
    let duplicates = 0;

    const latencies = [];
    const distribution = {};
    const errors = {};
    const codes = new Set();

    const start = performance.now();

    async function worker() {
        while (true) {
            const index = nextIndex++;

            if (index >= total) return;

            const requestStart = performance.now();

            try {
                const response =
                    await sendRequest(mode, index);

                const instance =
                    response.headers.get("x-instance-id")
                    || "unknown";

                distribution[instance] =
                    (distribution[instance] || 0) + 1;

                const expectedStatus =
                    mode === "redirect" ? 302 : 201;

                if (response.status !== expectedStatus) {
                    await response.text();
                    throw new Error(
                        `HTTP ${response.status}`
                    );
                }

                if (mode === "creation") {
                    const data = await response.json();

                    if (!data.shortCode?.startsWith("sf_")) {
                        throw new Error("Invalid Snowflake code");
                    }

                    if (codes.has(data.shortCode)) {
                        duplicates++;
                    }

                    codes.add(data.shortCode);

                } else {
                    const timing =
                        response.headers.get("server-timing")
                        || "";

                    if (timing.includes('cache;desc="HIT"')) {
                        cacheHits++;
                    }

                    if (timing.includes('dbread;desc="true"')) {
                        dbReads++;
                    }

                    await response.arrayBuffer();
                }

                successful++;

                latencies.push(
                    performance.now() - requestStart
                );

            } catch (error) {
                failed++;

                errors[error.message] =
                    (errors[error.message] || 0) + 1;
            }
        }
    }

    await Promise.all(
        Array.from({ length: concurrency }, () => worker())
    );

    const duration = (performance.now() - start) / 1000;

    latencies.sort((a, b) => a - b);

    return {
        requests: total,
        successful,
        failed,
        throughput: round(successful / duration),
        avg: successful
            ? round(
                latencies.reduce((a, b) => a + b, 0)
                / latencies.length
            )
            : null,
        p50: successful
            ? round(percentile(latencies, 0.50))
            : null,
        p95: successful
            ? round(percentile(latencies, 0.95))
            : null,
        p99: successful
            ? round(percentile(latencies, 0.99))
            : null,
        cacheHits,
        dbReads,
        duplicates,
        distribution,
        errors
    };
}

async function verifyInstances() {
    const instances = new Set();

    for (let i = 0; i < 100; i++) {
        const response = await fetch(
            `${BASE_URL}/health`,
            { signal: AbortSignal.timeout(5000) }
        );

        if (!response.ok) {
            throw new Error("Health check failed");
        }

        const data = await response.json();
        instances.add(data.instanceId);
    }

    console.log("Detected instances:", [...instances]);

    if (instances.size !== EXPECTED_INSTANCES) {
        throw new Error(
            `Expected ${EXPECTED_INSTANCES} instances, ` +
            `found ${instances.size}`
        );
    }
}

async function main() {
    await verifyInstances();

    const summary = [];

    console.log(
        `\nBenchmarking ${EXPECTED_INSTANCES} backend instances`
    );

    for (const mode of ["redirect", "creation"]) {
        for (const concurrency of CONCURRENCIES) {
            console.log(
                `\n--- ${mode.toUpperCase()} | ` +
                `Concurrency ${concurrency} ---`
            );

            const warmup = await benchmark(
                mode, WARMUP, concurrency
            );

            if (warmup.failed > 0) {
                console.log(warmup.errors);
                throw new Error("Warmup failed");
            }

            const results = [];

            for (let run = 1; run <= RUNS; run++) {
                console.log(`\nRun ${run}/${RUNS}`);

                const result = await benchmark(
                    mode, REQUESTS, concurrency
                );

                results.push(result);

                console.log({
                    ...result,
                    distribution: undefined
                });

                console.table(result.distribution);

                await new Promise(
                    resolve => setTimeout(resolve, 1000)
                );
            }

            const valid = results.filter(
                r => r.failed === 0 && r.duplicates === 0
            );

            summary.push({
                instances: EXPECTED_INSTANCES,
                mode,
                concurrency,
                medianRPS: valid.length
                    ? median(valid.map(r => r.throughput))
                    : null,
                medianAvg: valid.length
                    ? median(valid.map(r => r.avg))
                    : null,
                medianP50: valid.length
                    ? median(valid.map(r => r.p50))
                    : null,
                medianP95: valid.length
                    ? median(valid.map(r => r.p95))
                    : null,
                medianP99: valid.length
                    ? median(valid.map(r => r.p99))
                    : null,
                failures: results.reduce(
                    (sum, r) => sum + r.failed, 0
                ),
                validRuns: valid.length
            });
        }
    }

    console.log("\n===== FINAL BENCHMARK SUMMARY =====");
    console.table(summary);
}

main().catch(error => {
    console.error(error);
    process.exit(1);
});
