require("dotenv").config({
    path: require("node:path").resolve(__dirname, "../.env")
});

process.env.SHARDING_ENABLED = "true";
process.env.READ_REPLICA_ENABLED = "false";

const assert = require("node:assert/strict");
const { performance } = require("node:perf_hooks");

const {
    pool,
    connectDB,
    closeDB,
    getShardPool
} = require("../src/config/db");

const {
    getShardIndex
} = require("../src/utils/shardRouter");

const BATCH_SIZE = 5000;

const EXPECTED_TOTAL = 1396639;

const EXPECTED_COUNTS = [
    465637,
    465844,
    465158
];

async function getCount(dbPool) {
    const result = await dbPool.query(
        "SELECT COUNT(*) FROM urls"
    );

    return Number(result.rows[0].count);
}

async function verifyBatch(shardIndex, rows) {
    if (!rows.length) return 0;

    const destination = getShardPool(shardIndex);

    const codes = rows.map(row => row.short_code);

    const result = await destination.query(`
        SELECT
            id,
            short_code,
            original_url,
            created_at::text AS created_at,
            expires_at::text AS expires_at
        FROM urls
        WHERE short_code = ANY($1::varchar[])
    `, [codes]);

    assert.equal(
        result.rows.length,
        rows.length,
        `Missing records in shard ${shardIndex}`
    );

    const destinationMap = new Map(
        result.rows.map(row => [
            row.short_code,
            row
        ])
    );

    for (const source of rows) {
        const target = destinationMap.get(
            source.short_code
        );

        assert.ok(
            target,
            `Missing code: ${source.short_code}`
        );

        assert.equal(
            getShardIndex(target.short_code),
            shardIndex
        );

        assert.deepEqual(
            target,
            source,
            `Record mismatch: ${source.short_code}`
        );
    }

    return rows.length;
}

async function main() {
    const startedAt = performance.now();

    try {
        await connectDB();

        const sourceCount = await getCount(pool);

        assert.equal(
            sourceCount,
            EXPECTED_TOTAL,
            "Source record count changed"
        );

        let lastId = "0";
        let processed = 0;

        const verified = [0, 0, 0];

        console.log(
            "Starting full record verification..."
        );

        while (true) {
            const result = await pool.query(`
                SELECT
                    id,
                    short_code,
                    original_url,
                    created_at::text AS created_at,
                    expires_at::text AS expires_at
                FROM urls
                WHERE id > $1
                ORDER BY id
                LIMIT $2
            `, [lastId, BATCH_SIZE]);

            const rows = result.rows;

            if (!rows.length) break;

            const groups = [[], [], []];

            for (const row of rows) {
                const shardIndex =
                    getShardIndex(row.short_code);

                groups[shardIndex].push(row);
            }

            const [verified1, verified2] =
                await Promise.all([
                    verifyBatch(1, groups[1]),
                    verifyBatch(2, groups[2])
                ]);

            // Shard 0 records remain in their
            // original database.
            verified[0] += groups[0].length;

            verified[1] += verified1;
            verified[2] += verified2;

            lastId = rows[rows.length - 1].id;

            processed += rows.length;

            if (
                processed % 50000 === 0 ||
                processed === sourceCount
            ) {
                console.log(
                    `Verified ${processed}/${sourceCount}` +
                    ` (${(processed / sourceCount * 100).toFixed(2)}%)`
                );
            }
        }

        assert.equal(processed, EXPECTED_TOTAL);

        assert.deepEqual(
            verified,
            EXPECTED_COUNTS
        );

        const actualCounts = await Promise.all([
            getCount(getShardPool(0)),
            getCount(getShardPool(1)),
            getCount(getShardPool(2))
        ]);

        assert.equal(
            actualCounts[0],
            EXPECTED_TOTAL
        );

        assert.equal(
            actualCounts[1],
            EXPECTED_COUNTS[1]
        );

        assert.equal(
            actualCounts[2],
            EXPECTED_COUNTS[2]
        );

        console.log("\n--- VERIFICATION SUMMARY ---");

        console.table(
            verified.map((count, shard) => ({
                shard,
                verifiedRecords: count,
                expectedRecords:
                    EXPECTED_COUNTS[shard],
                currentRecords:
                    actualCounts[shard],
                status: "PASS"
            }))
        );

        const duration =
            (performance.now() - startedAt) / 1000;

        console.log(
            "Total verified:", processed
        );

        console.log(
            "Copied records verified:",
            verified[1] + verified[2]
        );

        console.log(
            "Duration:",
            duration.toFixed(2),
            "seconds"
        );

        console.log(
            "\nAll migration verification checks passed."
        );

        console.log(
            "No source records have been deleted."
        );

    } finally {
        await closeDB();
    }
}

main().catch(error => {
    console.error(
        "Verification failed:",
        error
    );

    process.exitCode = 1;
});

