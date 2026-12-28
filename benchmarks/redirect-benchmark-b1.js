
const { performance } = require("perf_hooks");

const BASE_URL = "http://localhost:3000/r";

const TOTAL_REQUESTS = 2000;
const CONCURRENCY = 50;
const WARMUP_REQUESTS = 200;

// B0 PostgreSQL baseline
const BASELINE = {
    avgLatency: 25.03,
    p50: 23.93,
    p95: 39.74,
    avgDbLatency: 9.75,
    throughput: 1975.28,
    dbReads: 2000
};

const SHORT_CODES = [
    "1q2-m_u","PMCmK9d","OE6_Pez","MTQ1r2C","dP0gG5X","8G7ZDWf","ytGyv_E","8Co-znQ","GC7cGnZ","qmxuxT1",
    "lefkHph","GFwxig_","q0IbM5h","ZqBBy6A","ZHAN-Yn","vdIX-M2","8-JPdbh","Px66TYV","qoPu6mL","S8i3qFp",
    "KSkc8hG","r77QsH3","9BANLr7","Eek56xD","WylPftx","NwNcdAQ","nxXuZUF","gx1fGfb","TaVELk_","_pDiOBO",
    "i-lKr6G","Ut3ouz_","7v4EL1g","vFHye4N","ZI8rjcB","ILF-KQA","Nn5x8HU","xZliTJ7","o-ELlxj","keI7lY-",
    "79RONrS","u5lYb1n","SzEFFuN","mfT5kaq","hjmFyA6","x46lsNK","Aiwf0KX","P0r3TMX","XXE_CEE","AaorKVE",
    "LgAnOWE","vyA-DnO","9srvrby","Qf2IX1v","XgblQC3","12yNmO7","ScX8lYb","oDYLHzW","jhaIrLE","r7nEGGF",
    "Rqp7s0t","bWfgn3N","vgnYGdD","Dj29Wwp","ygZlBxq","kdY4ZYc","KzO2Ims","wX7oHla","-SgDeSI","u9_vn7C",
    "ifIoGLC","THVdr5Q","FDQlyyq","O2DXAnw","YJBAks0","2NI1HHm","DinYDA3","WTfp2UU","WKYFlTo","pT5cSP8",
    "imJ2ovx","gr9xLF4","fzKLGBE","TnKubxW","bJgF8Vj","K56otOs","7MjpYt8","WP2rLZ_","lytTi92","Vh2Rbsm",
    "gztrI7m","QCALGbW","XoFSorV","CctqEwU","jhZFEXe","Ez4Dbwq","nhXZzVw","mt-v5Jy","_cGwuIh","XmmLpXy"
];

async function sendRequest(shortCode) {
    const start = performance.now();

    try {
        const response = await fetch(
            `${BASE_URL}/${shortCode}`,
            {
                redirect: "manual"
            }
        );

        const latency = performance.now() - start;

        const timing = response.headers.get("server-timing");

        // Extract database timing
        const dbMatch = timing?.match(/db;dur=([\d.]+)/);

        const dbQueryMs = dbMatch
            ? Number(dbMatch[1])
            : null;

        // Extract cache status
        const cacheMatch = timing?.match(
            /cache;desc="(HIT|MISS)"/
        );

        const cacheStatus = cacheMatch
            ? cacheMatch[1]
            : "UNKNOWN";

        return {
            latency,
            dbQueryMs,
            cacheStatus,
            success: response.status === 302,
            status: response.status
        };

    } catch (error) {
        return {
            latency: performance.now() - start,
            dbQueryMs: null,
            cacheStatus: "UNKNOWN",
            success: false,
            status: "ERROR"
        };
    }
}

async function runBatch(totalRequests) {
    const results = [];
    let completed = 0;

    const start = performance.now();

    const workers = Array.from(
        { length: CONCURRENCY },
        async () => {
            while (true) {
                const current = completed++;

                if (current >= totalRequests) break;

                const shortCode =
                    SHORT_CODES[current % SHORT_CODES.length];

                const result = await sendRequest(shortCode);

                results.push(result);
            }
        }
    );

    await Promise.all(workers);

    const duration =
        (performance.now() - start) / 1000;

    return { results, duration };
}

function percentile(values, p) {
    const sorted = [...values].sort((a, b) => a - b);

    const index = Math.ceil(p * sorted.length) - 1;

    return sorted[Math.max(0, index)];
}

function average(values) {
    if (values.length === 0) return null;

    return values.reduce(
        (sum, value) => sum + value, 0
    ) / values.length;
}

function reduction(baseline, current) {
    return ((baseline - current) / baseline) * 100;
}

async function main() {

    // 1. Health check
    console.log("Checking server...");

    try {
        const health = await fetch(
            "http://localhost:3000/health"
        );

        if (!health.ok) {
            throw new Error("Health check failed");
        }

    } catch (error) {
        console.error(
            "Server is not reachable. Start your server first."
        );

        process.exit(1);
    }

    // 2. Warmup
    console.log("Warming up...");

    const warmup = await runBatch(WARMUP_REQUESTS);

    const warmupHits = warmup.results.filter(
        r => r.cacheStatus === "HIT"
    ).length;

    const warmupMisses = warmup.results.filter(
        r => r.cacheStatus === "MISS"
    ).length;

    console.log(`Warmup cache hits: ${warmupHits}`);
    console.log(`Warmup cache misses: ${warmupMisses}`);

    // 3. Run measured benchmark
    console.log("Running B1 Redis benchmark...");

    const { results, duration } =
        await runBatch(TOTAL_REQUESTS);

    // 4. HTTP metrics
    const successful = results.filter(
        r => r.success
    ).length;

    const failed = results.length - successful;

    const latencies = results.map(
        r => r.latency
    );

    const avgLatency = average(latencies);
    const p50 = percentile(latencies, 0.50);
    const p95 = percentile(latencies, 0.95);

    const throughput = results.length / duration;

    // 5. Cache metrics
    const cacheHits = results.filter(
        r => r.cacheStatus === "HIT"
    ).length;

    const cacheMisses = results.filter(
        r => r.cacheStatus === "MISS"
    ).length;

    const unknownCacheStatus = results.filter(
        r => r.cacheStatus === "UNKNOWN"
    ).length;

    const knownCacheRequests = cacheHits + cacheMisses;

    const cacheHitRatio = knownCacheRequests > 0
        ? (cacheHits / knownCacheRequests) * 100
        : null;

    // 6. Database metrics
    // Exclude cache hits because they never query PostgreSQL.
    const dbLatencies = results
        .filter(
            r => r.cacheStatus === "MISS" &&
                 r.dbQueryMs !== null
        )
        .map(r => r.dbQueryMs);

    const avgDbLatency = average(dbLatencies);

    // For successful, instrumented requests,
    // each cache miss corresponds to one DB read.
    const dbReads = dbLatencies.length;

    const validComparison =
        failed === 0 &&
        unknownCacheStatus === 0 &&
        dbReads === cacheMisses;

    const dbReadReduction = validComparison
        ? reduction(BASELINE.dbReads, dbReads)
        : null;

    // 7. Compare against B0
    const avgLatencyReduction = reduction(
        BASELINE.avgLatency,
        avgLatency
    );

    const p50Reduction = reduction(
        BASELINE.p50,
        p50
    );

    const p95Reduction = reduction(
        BASELINE.p95,
        p95
    );

    const throughputImprovement =
        ((throughput - BASELINE.throughput) /
            BASELINE.throughput) * 100;

    const throughputMultiplier =
        throughput / BASELINE.throughput;

    // 8. Display results
    console.log(
        "\n--- B1 Redis + PostgreSQL Benchmark ---"
    );

    console.log(`Requests: ${results.length}`);
    console.log(`Successful: ${successful}`);
    console.log(`Failed: ${failed}`);
    console.log(`Concurrency: ${CONCURRENCY}`);

    console.log("\n--- HTTP Performance ---");

    console.log(
        `Average HTTP latency: ${avgLatency.toFixed(2)} ms`
    );

    console.log(
        `P50 HTTP latency: ${p50.toFixed(2)} ms`
    );

    console.log(
        `P95 HTTP latency: ${p95.toFixed(2)} ms`
    );

    console.log(
        `Throughput: ${throughput.toFixed(2)} requests/sec`
    );

    console.log(
        `Duration: ${duration.toFixed(2)} seconds`
    );

    console.log("\n--- Cache Performance ---");

    console.log(`Cache hits: ${cacheHits}`);
    console.log(`Cache misses: ${cacheMisses}`);
    console.log(`Unknown cache status: ${unknownCacheStatus}`);

    console.log(
        `Cache hit ratio: ${
            cacheHitRatio !== null
                ? cacheHitRatio.toFixed(2) + "%"
                : "N/A"
        }`
    );

    console.log("\n--- Database Performance ---");

    console.log(`Observed PostgreSQL reads: ${dbReads}`);

    console.log(
        `Average DB call latency: ${
            avgDbLatency !== null
                ? avgDbLatency.toFixed(2) + " ms"
                : "N/A (no database calls measured)"
        }`
    );

    console.log(`DB timing samples: ${dbLatencies.length}`);

    console.log(
        `Database read reduction: ${
            dbReadReduction !== null
                ? dbReadReduction.toFixed(2) + "%"
                : "N/A (incomplete measurements)"
        }`
    );

    console.log("\n--- B0 vs B1 Comparison ---");

    if (validComparison) {
        console.log(
            `Average latency reduction: ${avgLatencyReduction.toFixed(2)}%`
        );

        console.log(
            `P50 latency reduction: ${p50Reduction.toFixed(2)}%`
        );

        console.log(
            `P95 latency reduction: ${p95Reduction.toFixed(2)}%`
        );

        console.log(
            `Throughput improvement: ${throughputImprovement.toFixed(2)}%`
        );

        console.log(
            `Throughput multiplier: ${throughputMultiplier.toFixed(2)}x`
        );
    } else {
        console.log(
            "Comparison invalid: failed requests or missing instrumentation."
        );
    }

    console.log("\nBenchmark completed.");
}

main();
