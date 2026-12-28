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

// Copy a batch to its destination shard
async function insertBatch(shardIndex, rows) {
    if (!rows.length) return 0;

    const destination = getShardPool(shardIndex);

    const values = [];
    const placeholders = [];

    for (let i = 0; i < rows.length; i++) {
        const row = rows[i];
        const offset = i * 5;

        placeholders.push(
            `($${offset + 1}, $${offset + 2},
              $${offset + 3}, $${offset + 4},
              $${offset + 5})`
        );

        values.push(
            row.id,
            row.short_code,
            row.original_url,
            row.created_at,
            row.expires_at
        );
    }

    const result = await destination.query(`
        INSERT INTO urls (
            id,
            short_code,
            original_url,
            created_at,
            expires_at
        )
        VALUES ${placeholders.join(",")}
        ON CONFLICT (short_code) DO NOTHING
    `, values);

    return result.rowCount;
}

async function getCount(dbPool) {
    const result = await dbPool.query(`
        SELECT COUNT(*) FROM urls
    `);

    return Number(result.rows[0].count);
}

async function main() {
    const startedAt = performance.now();

    try {
        await connectDB();

        const sourceCount = await getCount(pool);

        console.log("Source records:", sourceCount);
        console.log("Batch size:", BATCH_SIZE);
        console.log("Starting copy-only migration...\n");

        let lastId = "0";
        let processed = 0;

        const expectedCounts = [0, 0, 0];
        const insertedCounts = [0, 0, 0];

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

                expectedCounts[shardIndex]++;
            }

            // Shard 0 records already exist.
            // Copy only Shard 1 and Shard 2 records.
            const [inserted1, inserted2] =
                await Promise.all([
                    insertBatch(1, groups[1]),
                    insertBatch(2, groups[2])
                ]);

            insertedCounts[1] += inserted1;
            insertedCounts[2] += inserted2;

            lastId = rows[rows.length - 1].id;
            processed += rows.length;

            if (
                processed % 50000 === 0 ||
                processed === sourceCount
            ) {
                const elapsed =
                    (performance.now() - startedAt) / 1000;

                console.log(
                    `Processed ${processed}/${sourceCount}` +
                    ` (${(processed / sourceCount * 100).toFixed(2)}%)` +
                    ` | ${Math.round(processed / elapsed)} rows/sec`
                );
            }
        }

        assert.equal(processed, sourceCount);

        const actualCounts = await Promise.all([
            getCount(getShardPool(0)),
            getCount(getShardPool(1)),
            getCount(getShardPool(2))
        ]);

        const summary = expectedCounts.map(
            (expected, shard) => ({
                shard,
                expectedFinalRecords: expected,
                newlyInserted: insertedCounts[shard],
                currentRecords: actualCounts[shard],
                expectedPercentage:
                    (expected / sourceCount * 100)
                        .toFixed(4) + "%"
            })
        );

        console.log("\n--- MIGRATION COPY SUMMARY ---");
        console.table(summary);

        // Verify source remains untouched
        assert.equal(actualCounts[0], sourceCount);

        // Verify destination counts
        assert.equal(
            actualCounts[1],
            expectedCounts[1],
            "Shard 1 count mismatch"
        );

        assert.equal(
            actualCounts[2],
            expectedCounts[2],
            "Shard 2 count mismatch"
        );

        const duration =
            (performance.now() - startedAt) / 1000;

        console.log(
            "Duration:",
            duration.toFixed(2),
            "seconds"
        );

        console.log(
            "Copy throughput:",
            (processed / duration).toFixed(2),
            "source rows/sec"
        );

        console.log("\nCopy stage completed successfully.");

        console.log(
            "Original Shard 0 records remain untouched."
        );

        console.log(
            "Full record verification is required before deletion."
        );

    } finally {
        await closeDB();
    }
}

main().catch(error => {
    console.error("Migration failed:", error);
    process.exitCode = 1;
});

