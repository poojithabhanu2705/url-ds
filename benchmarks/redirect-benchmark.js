const { performance } = require("perf_hooks");

const BASE_URL = "http://localhost:3000/r";

const TOTAL_REQUESTS = 2000;
const CONCURRENCY = 50;
const WARMUP_REQUESTS = 200;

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
        const response = await fetch(`${BASE_URL}/${shortCode}`, {
            redirect: "manual"
        });

        const latency = performance.now() - start;

        const timing = response.headers.get("server-timing");
        const match = timing?.match(/db;dur=([\d.]+)/);

        const dbQueryMs = match ? Number(match[1]) : null;

        return {
            latency,
            dbQueryMs,
            success: response.status === 302,
            status: response.status
        };

    } catch (error) {
        return {
            latency: performance.now() - start,
            dbQueryMs: null,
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

    const duration = (performance.now() - start) / 1000;

    return { results, duration };
}

function percentile(values, p) {
    const sorted = [...values].sort((a, b) => a - b);
    const index = Math.ceil(p * sorted.length) - 1;

    return sorted[Math.max(0, index)];
}

async function main() {
    console.log("Checking server...");

    try {
        const health = await fetch("http://localhost:3000/health");

        if (!health.ok) {
            throw new Error("Health check failed");
        }
    } catch (error) {
        console.error("Server is not reachable. Start your server first.");
        process.exit(1);
    }

    console.log("Warming up...");

    await runBatch(WARMUP_REQUESTS);

    console.log("Running instrumented baseline benchmark...");

    const { results, duration } = await runBatch(TOTAL_REQUESTS);

    const latencies = results.map(r => r.latency);

    const dbLatencies = results
        .map(r => r.dbQueryMs)
        .filter(value => value !== null);

    const successful = results.filter(r => r.success).length;
    const failed = results.length - successful;

    const avgLatency =
        latencies.reduce((sum, value) => sum + value, 0) /
        latencies.length;

    const avgDbLatency = dbLatencies.length
        ? dbLatencies.reduce((sum, value) => sum + value, 0) /
          dbLatencies.length
        : 0;

    const throughput = results.length / duration;

    console.log("\n--- B0 PostgreSQL Baseline (Instrumented) ---");

    console.log(`Requests: ${results.length}`);
    console.log(`Successful: ${successful}`);
    console.log(`Failed: ${failed}`);

    console.log(`Average HTTP latency: ${avgLatency.toFixed(2)} ms`);
    console.log(`P50 HTTP latency: ${percentile(latencies, 0.50).toFixed(2)} ms`);
    console.log(`P95 HTTP latency: ${percentile(latencies, 0.95).toFixed(2)} ms`);

    console.log(`Average DB call latency: ${avgDbLatency.toFixed(2)} ms`);
    console.log(`DB timing samples: ${dbLatencies.length}`);

    console.log(`Throughput: ${throughput.toFixed(2)} requests/sec`);
    console.log(`Duration: ${duration.toFixed(2)} seconds`);
}

main();