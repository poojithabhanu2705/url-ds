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

const EXPECTED_TOTAL = 1396639;

const EXPECTED_COUNTS = [
    465637,
    465844,
    465158
];

const EXPECTED_DELETIONS = 931002;
const BATCH_SIZE = 5000;

async function getCount(dbPool) {
    const result = await dbPool.query(
        "SELECT COUNT(*) FROM urls"
    );

    return Number(result.rows[0].count);
}

async function verifyDestination(shardIndex, rows) {
    if (!rows.length) return;

    const result = await getShardPool(shardIndex).query(`
        SELECT
            id,
            short_code,
            original_url,
            created_at::text AS created_at,
            expires_at::text AS expires_at
        FROM urls
        WHERE short_code = ANY($1::varchar[])
    `, [rows.map(row => row.short_code)]);

    assert.equal(result.rows.length, rows.length);

    const destinationMap = new Map(
        result.rows.map(row => [row.short_code, row])
    );

    for (const row of rows) {
        assert.deepEqual(
            destinationMap.get(row.short_code),
            row,
            `Destination mismatch: ${row.short_code}`
        );
    }
}

async function verifyShard(shardIndex) {
    const dbPool = getShardPool(shardIndex);

    let lastId = "0";
    let verified = 0;

    while (true) {
        const result = await dbPool.query(`
            SELECT id, short_code
            FROM urls
            WHERE id > $1
            ORDER BY id
            LIMIT $2
        `, [lastId, BATCH_SIZE]);

        if (!result.rows.length) break;

        for (const row of result.rows) {
            assert.equal(
                getShardIndex(row.short_code),
                shardIndex,
                `Misplaced record: ${row.short_code}`
            );

            verified++;
        }

        lastId =
            result.rows[result.rows.length - 1].id;
    }

    assert.equal(
        verified,
        EXPECTED_COUNTS[shardIndex]
    );

    return verified;
}

async function synchronizeSequence(shardIndex) {
    const dbPool = getShardPool(shardIndex);

    const result = await dbPool.query(`
        SELECT setval(
            pg_get_serial_sequence('public.urls', 'id'),
            COALESCE(MAX(id), 1),
            COUNT(*) > 0
        ) AS sequence_value
        FROM urls
    `);

    return result.rows[0].sequence_value;
}

async function main() {
    const startedAt = performance.now();

    let client = null;
    let transactionActive = false;

    try {
        await connectDB();

        const initialCounts = await Promise.all([
            getCount(getShardPool(0)),
            getCount(getShardPool(1)),
            getCount(getShardPool(2))
        ]);

        assert.deepEqual(initialCounts, [
            EXPECTED_TOTAL,
            EXPECTED_COUNTS[1],
            EXPECTED_COUNTS[2]
        ]);

        console.log("Initial counts verified.");

        // Verify destination placement before deletion.
        await Promise.all([
            verifyShard(1),
            verifyShard(2)
        ]);

        console.log("Destination routing verified.");

        client = await pool.connect();

        await client.query("BEGIN");
        transactionActive = true;

        // Prevent concurrent source writes.
        await client.query(`
            LOCK TABLE urls IN SHARE ROW EXCLUSIVE MODE
        `);

        assert.equal(
            await getCount(client),
            EXPECTED_TOTAL
        );

        let lastId = "0";
        let processed = 0;
        let deleted = 0;

        console.log("Starting transactional deletion...");

        while (true) {
            const result = await client.query(`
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
                groups[getShardIndex(row.short_code)]
                    .push(row);
            }

            // Recheck copied records before deleting.
            await Promise.all([
                verifyDestination(1, groups[1]),
                verifyDestination(2, groups[2])
            ]);

            const idsToDelete = [
                ...groups[1],
                ...groups[2]
            ].map(row => row.id);

            if (idsToDelete.length) {
                const deletion = await client.query(`
                    DELETE FROM urls
                    WHERE id = ANY($1::bigint[])
                `, [idsToDelete]);

                assert.equal(
                    deletion.rowCount,
                    idsToDelete.length
                );

                deleted += deletion.rowCount;
            }

            lastId = rows[rows.length - 1].id;

            processed += rows.length;

            if (
                processed % 50000 === 0 ||
                processed === EXPECTED_TOTAL
            ) {
                console.log(
                    `Processed: ${processed}/${EXPECTED_TOTAL}` +
                    ` | Deleted: ${deleted}`
                );
            }
        }

        assert.equal(processed, EXPECTED_TOTAL);

        assert.equal(deleted, EXPECTED_DELETIONS);

        const remaining = await getCount(client);

        assert.equal(
            remaining,
            EXPECTED_COUNTS[0]
        );

        await client.query("COMMIT");

        transactionActive = false;

        client.release();
        client = null;

        console.log("Deletion committed successfully.");

        // Synchronize new shard sequences.
        // Preserve Shard 0's existing sequence.
        const sequences = await Promise.all([
            synchronizeSequence(1),
            synchronizeSequence(2)
        ]);

        console.log(
            "Shard 1 sequence:", sequences[0]
        );

        console.log(
            "Shard 2 sequence:", sequences[1]
        );

        // Verify every remaining record's placement.
        const finalCounts = await Promise.all([
            verifyShard(0),
            verifyShard(1),
            verifyShard(2)
        ]);

        assert.deepEqual(
            finalCounts,
            EXPECTED_COUNTS
        );

        const finalTotal = finalCounts.reduce(
            (sum, count) => sum + count,
            0
        );

        assert.equal(finalTotal, EXPECTED_TOTAL);

        console.log("\n--- FINAL MIGRATION SUMMARY ---");

        console.table(
            finalCounts.map((count, shard) => ({
                shard,
                port: [5432, 5434, 5435][shard],
                records: count,
                percentage:
                    (count / finalTotal * 100)
                        .toFixed(4) + "%",
                routing: "PASS"
            }))
        );

        console.log("Original total:", EXPECTED_TOTAL);
        console.log("Final total:", finalTotal);
        console.log("Source records removed:", deleted);

        console.log(
            "Duration:",
            ((performance.now() - startedAt) / 1000)
                .toFixed(2),
            "seconds"
        );

        console.log(
            "\nMigration finalized successfully."
        );

    } catch (error) {
        if (client && transactionActive) {
            await client.query("ROLLBACK");

            console.error(
                "Source deletion rolled back."
            );
        }

        throw error;

    } finally {
        if (client) {
            client.release();
        }

        await closeDB();
    }
}

main().catch(error => {
    console.error("Finalization failed:", error);
    process.exitCode = 1;
});
