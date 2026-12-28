require("dotenv").config({
    path: require("node:path").resolve(__dirname, "../.env")
});

process.env.SHARDING_ENABLED = "true";
process.env.READ_REPLICA_ENABLED = "true";

const assert = require("node:assert/strict");
const { performance } = require("node:perf_hooks");
const { randomUUID } = require("node:crypto");

const {
    connectDB,
    closeDB,
    getShardPool
} = require("../src/config/db");

const {
    getShardIndex
} = require("../src/utils/shardRouter");

const BASE_URL = "http://localhost:8080";

const BACKENDS = [
    "http://localhost:3001",
    "http://localhost:3002",
    "http://localhost:3003",
    "http://localhost:3004"
];

const TOTAL_CREATIONS = 300;
const CONCURRENCY = 20;

const RUN_ID = randomUUID();

const results = [];

const sleep = ms =>
    new Promise(resolve => setTimeout(resolve, ms));

async function test(name, fn) {
    const start = performance.now();

    await fn();

    results.push({
        test: name,
        status: "PASS",
        durationMs:
            (performance.now() - start).toFixed(2)
    });

    console.log(`PASS: ${name}`);
}

async function createUrl(originalUrl, expiresAt = null) {
    const response = await fetch(`${BASE_URL}/urls`, {
        method: "POST",

        headers: {
            "Content-Type": "application/json"
        },

        body: JSON.stringify({
            originalUrl,
            expiresAt
        }),

        signal: AbortSignal.timeout(15000)
    });

    assert.equal(response.status, 201);

    const body = await response.json();

    const shardHeader =
        response.headers.get("x-shard-id");

    assert.notEqual(shardHeader, null);

    const shardIndex = Number(shardHeader);

    assert.equal(
        shardIndex,
        getShardIndex(body.shortCode)
    );

    assert.ok(
        body.shortCode.startsWith("sf_")
    );

    return {
        ...body,
        shardIndex
    };
}

async function redirect(shortCode, baseUrl = BASE_URL) {
    return fetch(
        `${baseUrl}/r/${encodeURIComponent(shortCode)}`,
        {
            redirect: "manual",
            signal: AbortSignal.timeout(15000)
        }
    );
}

function getMetric(response, name) {
    const header =
        response.headers.get("server-timing") || "";

    const pattern = new RegExp(
        `(?:^|,\\s*)${name};desc="([^"]+)"`
    );

    return header.match(pattern)?.[1] ?? null;
}

async function getExistingUrl(shardIndex) {
    const result = await getShardPool(shardIndex).query(`
        SELECT short_code, original_url
        FROM urls
        WHERE short_code LIKE 'bench%'
          AND expires_at IS NULL
        ORDER BY id
        LIMIT 1
    `);

    assert.equal(result.rows.length, 1);

    return result.rows[0];
}

async function verifyPhysicalPlacement(created) {
    const codes = created.map(url => url.shortCode);

    const expected = new Map(
        created.map(url => [
            url.shortCode,
            url
        ])
    );

    const counts = [0, 0, 0];

    const seen = new Set();

    for (let shard = 0; shard < 3; shard++) {
        const result = await getShardPool(shard).query(`
            SELECT
                short_code,
                original_url
            FROM urls
            WHERE short_code = ANY($1::varchar[])
        `, [codes]);

        counts[shard] = result.rows.length;

        for (const row of result.rows) {
            const url = expected.get(row.short_code);

            assert.ok(url);

            assert.equal(url.shardIndex, shard);

            assert.equal(
                row.original_url,
                url.originalUrl
            );

            assert.ok(
                !seen.has(row.short_code),
                `Duplicate across shards: ${row.short_code}`
            );

            seen.add(row.short_code);
        }
    }

    assert.equal(seen.size, created.length);

    return counts;
}

async function main() {
    const startedAt = performance.now();

    try {
        await connectDB();

        const created = [];
        const existing = [];

        // ========================================
        // TEST 1: ALL BACKENDS AVAILABLE
        // ========================================

        await test("All four backends healthy", async () => {
            const workers = new Set();

            for (const backend of BACKENDS) {
                const response = await fetch(
                    `${backend}/health`,
                    {
                        signal: AbortSignal.timeout(5000)
                    }
                );

                assert.equal(response.status, 200);

                const body = await response.json();

                assert.ok(body.instanceId);

                assert.ok(body.workerId != null);

                workers.add(String(body.workerId));
            }

            assert.equal(workers.size, 4);
        });

        // ========================================
        // TEST 2: CONCURRENT URL CREATION
        // ========================================

        await test("300 concurrent-workload URL creations", async () => {
            for (
                let offset = 0;
                offset < TOTAL_CREATIONS;
                offset += CONCURRENCY
            ) {
                const batch = [];

                for (
                    let i = offset;
                    i < Math.min(
                        offset + CONCURRENCY,
                        TOTAL_CREATIONS
                    );
                    i++
                ) {
                    batch.push(
                        createUrl(
                            `https://example.com/sharding-e2e/${RUN_ID}/${i}`
                        )
                    );
                }

                created.push(
                    ...await Promise.all(batch)
                );
            }

            assert.equal(
                created.length,
                TOTAL_CREATIONS
            );
        });

        // ========================================
        // TEST 3: SHORT CODE UNIQUENESS
        // ========================================

        await test("Global short-code uniqueness", async () => {
            const unique = new Set(
                created.map(url => url.shortCode)
            );

            assert.equal(
                unique.size,
                TOTAL_CREATIONS
            );
        });

        // ========================================
        // TEST 4: PHYSICAL SHARD PLACEMENT
        // ========================================

        await test("Physical placement across all shards", async () => {
            const counts =
                await verifyPhysicalPlacement(created);

            assert.equal(
                counts.reduce((a, b) => a + b, 0),
                TOTAL_CREATIONS
            );

            for (const count of counts) {
                assert.ok(
                    count > 0,
                    "A shard received no writes"
                );
            }

            console.log("\nWrite distribution:");

            console.table(
                counts.map((count, shard) => ({
                    shard,
                    writes: count,
                    percentage:
                        (count / TOTAL_CREATIONS * 100)
                            .toFixed(2) + "%"
                }))
            );
        });

        // ========================================
        // TEST 5: NEW URL REDIRECTS
        // ========================================

        await test("All newly created URLs redirect correctly", async () => {
            for (
                let offset = 0;
                offset < created.length;
                offset += CONCURRENCY
            ) {
                const batch = created.slice(
                    offset,
                    offset + CONCURRENCY
                );

                await Promise.all(
                    batch.map(async url => {
                        const response =
                            await redirect(url.shortCode);

                        assert.equal(response.status, 302);

                        assert.equal(
                            response.headers.get("location"),
                            url.originalUrl
                        );

                        assert.equal(
                            response.headers.get("x-shard-id"),
                            String(url.shardIndex)
                        );
                    })
                );
            }
        });

        // ========================================
        // TEST 6: MIGRATED URL REDIRECTS
        // ========================================

        await test("Migrated URLs remain accessible", async () => {
            for (let shard = 0; shard < 3; shard++) {
                const url = await getExistingUrl(shard);

                existing.push(url);

                const response =
                    await redirect(url.short_code);

                assert.equal(response.status, 302);

                assert.equal(
                    response.headers.get("location"),
                    url.original_url
                );

                assert.equal(
                    response.headers.get("x-shard-id"),
                    String(shard)
                );
            }
        });

        // ========================================
        // TEST 7: DATABASE READ ROUTING
        // ========================================

        await test("Correct primary and replica routing", async () => {
            const { createClient } = require("redis");

            const redis = createClient({
                url: process.env.REDIS_URL
            });

            redis.on("error", error => {
                console.error(error.message);
            });

            await redis.connect();

            try {
                for (let shard = 0; shard < 3; shard++) {
                    const url = existing[shard];

                    // Force an uncached database read.
                    await redis.del(
                        `url:${url.short_code}`
                    );

                    const response =
                        await redirect(url.short_code);

                    assert.equal(response.status, 302);

                    const source =
                        getMetric(response, "dbsource");

                    const expectedSource =
                        shard === 0
                            ? "REPLICA"
                            : "PRIMARY";

                    assert.equal(
                        source,
                        expectedSource
                    );

                    assert.equal(
                        getMetric(response, "dbread"),
                        "1"
                    );

                    assert.equal(
                        getMetric(response, "primaryreads"),
                        shard === 0 ? "0" : "1"
                    );

                    assert.equal(
                        getMetric(response, "replicareads"),
                        shard === 0 ? "1" : "0"
                    );

                    console.log(
                        `Shard ${shard}: ${source}`
                    );
                }

            } finally {
                await redis.quit();
            }
        });

        // ========================================
        // TEST 8: CROSS-BACKEND CACHE SHARING
        // ========================================

        await test("Shared Redis cache across backends", async () => {
            for (let shard = 0; shard < 3; shard++) {
                const url = existing[shard];

                // Previous test populated Redis.
                for (const backend of BACKENDS) {
                    const response = await redirect(
                        url.short_code,
                        backend
                    );

                    assert.equal(response.status, 302);

                    assert.equal(
                        response.headers.get("location"),
                        url.original_url
                    );

                    assert.equal(
                        getMetric(response, "cache"),
                        "HIT"
                    );

                    assert.equal(
                        getMetric(response, "dbread"),
                        "0"
                    );

                    assert.equal(
                        getMetric(response, "dbsource"),
                        "NONE"
                    );

                    assert.equal(
                        response.headers.get("x-shard-id"),
                        String(shard)
                    );
                }
            }
        });

        // ========================================
        // TEST 9: NONEXISTENT URLS
        // ========================================

        await test("Nonexistent URLs return 404", async () => {
            const tested = new Set();

            for (let i = 0; tested.size < 3; i++) {
                const code =
                    `missing_${RUN_ID.slice(0, 8)}_${i}`;

                const shard = getShardIndex(code);

                if (tested.has(shard)) continue;

                const response = await redirect(code);

                assert.equal(response.status, 404);

                assert.equal(
                    response.headers.get("x-shard-id"),
                    String(shard)
                );

                tested.add(shard);
            }
        });

        // ========================================
        // TEST 10: URL EXPIRATION
        // ========================================

        await test("URL expiration across all shards", async () => {
            const expiring = new Map();

            for (
                let i = 0;
                i < 100 && expiring.size < 3;
                i++
            ) {
                const expiresAt = new Date(
                    Date.now() + 10000
                ).toISOString();

                const url = await createUrl(
                    `https://example.com/sharding-e2e/${RUN_ID}/expiry/${i}`,
                    expiresAt
                );

                if (!expiring.has(url.shardIndex)) {
                    expiring.set(url.shardIndex, url);
                }
            }

            assert.equal(expiring.size, 3);

            let latestExpiry = 0;

            for (const url of expiring.values()) {
                const response =
                    await redirect(url.shortCode);

                assert.equal(response.status, 302);

                latestExpiry = Math.max(
                    latestExpiry,
                    new Date(url.expiresAt).getTime()
                );
            }

            await sleep(
                Math.max(
                    0,
                    latestExpiry - Date.now() + 1000
                )
            );

            for (const url of expiring.values()) {
                const response =
                    await redirect(url.shortCode);

                assert.equal(response.status, 410);

                assert.equal(
                    response.headers.get("x-shard-id"),
                    String(url.shardIndex)
                );
            }
        });

        // ========================================
        // FINAL SUMMARY
        // ========================================

        console.log("\n--- SHARDING E2E SUMMARY ---");

        console.table(results);

        console.log(
            `Tests passed: ${results.length}/10`
        );

        console.log(
            "Total duration:",
            ((performance.now() - startedAt) / 1000)
                .toFixed(2),
            "seconds"
        );

        console.log("Test run ID:", RUN_ID);

        console.log(
            "\nAll sharding end-to-end tests passed."
        );

    } finally {
        await closeDB();
    }
}

main().catch(error => {
    console.error("\nE2E TEST FAILED:", error);

    console.table(results);

    process.exitCode = 1;
});
