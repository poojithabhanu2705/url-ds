const assert = require("node:assert/strict");

const {
    decodeBase62
} = require("../src/utils/base62");

const PORTS = [3001, 3002, 3003, 3004];
const CONCURRENCY = 10;
const DURATION_MS = 25000;

const seen = new Set();
const stats = new Map();

let duplicates = 0;
let failures = 0;
let successful = 0;

async function main() {
    const workers = new Map();

    for (const port of PORTS) {
        const response = await fetch(
            `http://localhost:${port}/health`
        );

        assert.equal(response.status, 200);

        const health = await response.json();

        workers.set(port, Number(health.workerId));

        stats.set(port, {
            port,
            workerId: Number(health.workerId),
            successful: 0,
            failed: 0
        });
    }

    assert.equal(
        new Set(workers.values()).size,
        PORTS.length,
        "Duplicate worker IDs detected"
    );

    const deadline = Date.now() + DURATION_MS;

    async function worker(port) {
        const stat = stats.get(port);

        while (Date.now() < deadline) {
            try {
                const response = await fetch(
                    `http://localhost:${port}/urls`,
                    {
                        method: "POST",
                        headers: {
                            "Content-Type": "application/json"
                        },
                        body: JSON.stringify({
                            originalUrl:
                                "https://example.com/distributed-snowflake-test"
                        }),
                        signal: AbortSignal.timeout(20000)
                    }
                );

                const data = await response.json();

                assert.equal(response.status, 201);

                assert.ok(
                    data.shortCode.startsWith("sf_")
                );

                const id = decodeBase62(
                    data.shortCode.slice(3)
                );

                const workerId = Number(
                    (id >> 12n) & 1023n
                );

                assert.equal(
                    workerId,
                    workers.get(port),
                    "Incorrect worker ID in generated code"
                );

                if (seen.has(data.shortCode)) {
                    duplicates++;

                    throw new Error(
                        "Duplicate short code detected"
                    );
                }

                seen.add(data.shortCode);

                successful++;
                stat.successful++;

            } catch (error) {
                failures++;
                stat.failed++;

                if (failures <= 10) {
                    console.error(
                        `Port ${port}:`,
                        error.message
                    );
                }
            }
        }
    }

    console.log("Testing distributed Snowflake generation...");

    await Promise.all(
        PORTS.flatMap(port =>
            Array.from(
                { length: CONCURRENCY },
                () => worker(port)
            )
        )
    );

    console.table([...stats.values()]);

    console.log({
        totalRequests: successful + failures,
        successful,
        failures,
        duplicates,
        uniqueShortCodes: seen.size
    });

    assert.equal(duplicates, 0);
    assert.equal(failures, 0);

    console.log("Distributed Snowflake test passed.");
}

main().catch(error => {
    console.error(error);
    process.exitCode = 1;
});
