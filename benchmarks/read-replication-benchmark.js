const { performance } = require("node:perf_hooks");
const { randomUUID } = require("node:crypto");

const BASE_URL =
    process.env.BASE_URL || "http://localhost:8080";

const MODE = process.argv[2];

const REQUESTS = 10000;
const WARMUP = 1000;
const RUNS = 3;
const CONCURRENCIES = [50, 100, 200];

const RUN_ID = randomUUID();

if (!["primary", "replica"].includes(MODE)) {
    console.error(
        "Usage: node benchmarks/read-replication-benchmark.js primary|replica"
    );
    process.exit(1);
}

function percentile(values, p) {
    if (!values.length) return 0;

    const sorted = [...values].sort((a, b) => a - b);

    return sorted[
        Math.max(0, Math.ceil(p * sorted.length) - 1)
    ];
}

function median(values) {
    const sorted = [...values].sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);

    return sorted.length % 2
        ? sorted[mid]
        : (sorted[mid - 1] + sorted[mid]) / 2;
}

function average(values) {
    return values.length
        ? values.reduce((a, b) => a + b, 0) / values.length
        : 0;
}

function timingValue(header, name) {
    const match = header.match(
        new RegExp(
            `(?:^|,\\s*)${name};desc="([^"]+)"`,
            "i"
        )
    );

    return match ? match[1] : null;
}

const sleep = ms =>
    new Promise(resolve => setTimeout(resolve, ms));

async function benchmark(total, concurrency, label) {

    let next = 0;
    let successful = 0;
    let failed = 0;

    let primaryReads = 0;
    let replicaReads = 0;
    let fallbacks = 0;
    let routingErrors = 0;
    let duplicateCodes = 0;

    const createdCodes = new Set();
    const readLatencies = [];
    const writeLatencies = [];

    const instances = {};
    const errors = {};

    const startedAt = performance.now();

    async function worker() {

        while (true) {

            const index = next++;

            if (index >= total) return;

            const isWrite = index % 10 === 0;

            const start = performance.now();

            try {

                let response;

                if (isWrite) {

                    response = await fetch(
                        `${BASE_URL}/urls`,
                        {
                            method: "POST",

                            headers: {
                                "Content-Type": "application/json"
                            },

                            body: JSON.stringify({
                                originalUrl:
                                    `https://example.com/replication-benchmark/${RUN_ID}/${label}/${index}`
                            }),

                            signal: AbortSignal.timeout(10000)
                        }
                    );

                    if (response.status !== 201) {
                        await response.text();

                        throw new Error(
                            `WRITE HTTP ${response.status}`
                        );
                    }

                    const body = await response.json();

                    if (!body.shortCode?.startsWith("sf_")) {
                        throw new Error("Invalid short code");
                    }

                    if (createdCodes.has(body.shortCode)) {
                        duplicateCodes++;
                    }

                    createdCodes.add(body.shortCode);

                    writeLatencies.push(
                        performance.now() - start
                    );

                } else {

                    const number =
                        ((index * 7919) % 1000000) + 1;

                    const shortCode =
                        "bench" +
                        String(number).padStart(7, "0");

                    response = await fetch(
                        `${BASE_URL}/r/${shortCode}`,
                        {
                            redirect: "manual",
                            signal: AbortSignal.timeout(10000)
                        }
                    );

                    if (response.status !== 302) {
                        await response.text();

                        throw new Error(
                            `READ HTTP ${response.status}`
                        );
                    }

                    const timing =
                        response.headers.get("server-timing") || "";

                    const primary = Number(
                        timingValue(timing, "primaryreads")
                    );

                    const replica = Number(
                        timingValue(timing, "replicareads")
                    );

                    const fallback =
                        timingValue(timing, "fallback");

                    const source =
                        timingValue(timing, "dbsource");

                    const cache =
                        timingValue(timing, "cache");

                    primaryReads += primary;
                    replicaReads += replica;

                    if (fallback && fallback !== "NONE") {
                        fallbacks++;
                    }

                    const expectedSource =
                        MODE === "primary"
                            ? "PRIMARY"
                            : "REPLICA";

                    if (
                        source !== expectedSource ||
                        cache !== "DISABLED" ||
                        primary !== (MODE === "primary" ? 1 : 0) ||
                        replica !== (MODE === "replica" ? 1 : 0)
                    ) {
                        routingErrors++;
                    }

                    await response.text();

                    readLatencies.push(
                        performance.now() - start
                    );
                }

                const instance =
                    response.headers.get("x-instance-id") ||
                    "unknown";

                instances[instance] =
                    (instances[instance] || 0) + 1;

                successful++;

            } catch (error) {

                failed++;

                errors[error.message] =
                    (errors[error.message] || 0) + 1;
            }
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
        concurrency,
        successful,
        failed,

        throughput: successful / duration,

        readAvg: average(readLatencies),
        readP50: percentile(readLatencies, 0.50),
        readP95: percentile(readLatencies, 0.95),
        readP99: percentile(readLatencies, 0.99),

        writeAvg: average(writeLatencies),
        writeP50: percentile(writeLatencies, 0.50),
        writeP95: percentile(writeLatencies, 0.95),
        writeP99: percentile(writeLatencies, 0.99),

        primaryReads,
        replicaReads,
        fallbacks,
        routingErrors,
        duplicateCodes,
        instances,
        errors
    };
}

async function verifyConfiguration() {

    const instances = new Set();

    for (let i = 0; i < 100; i++) {

        const response = await fetch(
            `${BASE_URL}/health`,
            { signal: AbortSignal.timeout(5000) }
        );

        if (!response.ok) {
            throw new Error("Health check failed");
        }

        const body = await response.json();

        instances.add(body.instanceId);
    }

    console.log("Detected instances:", [...instances]);

    if (instances.size !== 4 || instances.has(undefined)) {
        throw new Error("Expected four backend instances");
    }
}

async function main() {

    await verifyConfiguration();

    console.log(`\nReplication benchmark: ${MODE}`);

    const summary = [];

    for (const concurrency of CONCURRENCIES) {

        console.log(
            `\nConcurrency ${concurrency}: warming up`
        );

        const warmup = await benchmark(
            WARMUP,
            concurrency,
            `warmup-${concurrency}`
        );

        if (
            warmup.failed ||
            warmup.routingErrors ||
            warmup.duplicateCodes
        ) {
            console.log(warmup);
            throw new Error("Warmup validation failed");
        }

        const results = [];

        for (let run = 1; run <= RUNS; run++) {

            await sleep(1000);

            const result = await benchmark(
                REQUESTS,
                concurrency,
                `${concurrency}-${run}`
            );

            results.push(result);

            console.log(`\nRun ${run}`);
            console.log(JSON.stringify(result, null, 2));
        }

        const valid = results.filter(
            r =>
                r.failed === 0 &&
                r.routingErrors === 0 &&
                r.duplicateCodes === 0
        );

        if (!valid.length) {
            throw new Error("No valid benchmark runs");
        }

        const metric = name =>
            Number(
                median(valid.map(r => r[name])).toFixed(2)
            );

        const sum = name =>
            results.reduce((a, r) => a + r[name], 0);

        summary.push({
            concurrency,

            RPS: metric("throughput"),

            readAvg: metric("readAvg"),
            readP50: metric("readP50"),
            readP95: metric("readP95"),
            readP99: metric("readP99"),

            writeAvg: metric("writeAvg"),
            writeP50: metric("writeP50"),
            writeP95: metric("writeP95"),
            writeP99: metric("writeP99"),

            primaryReads: sum("primaryReads"),
            replicaReads: sum("replicaReads"),

            fallbacks: sum("fallbacks"),
            failures: sum("failed"),
            routingErrors: sum("routingErrors"),
            duplicates: sum("duplicateCodes"),

            validRuns: valid.length
        });
    }

    console.log(`\n--- ${MODE.toUpperCase()} SUMMARY ---`);

    console.table(summary);
}

main().catch(error => {
    console.error(error);
    process.exitCode = 1;
});