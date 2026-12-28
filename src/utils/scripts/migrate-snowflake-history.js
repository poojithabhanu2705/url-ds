require("dotenv").config();

const { pool } = require("../src/config/db");

const {
    decodeBase62
} = require("../src/utils/base62");

const MAX_TIMESTAMP = (1n << 41n) - 1n;
const BATCH_SIZE = 10000;

async function main() {
    const maxTimestamps = new Map();

    let lastId = "0";
    let processed = 0;

    console.log("Scanning existing Snowflake IDs...");

    while (true) {
        const result = await pool.query(
            `
            SELECT id, short_code
            FROM urls
            WHERE id > $1
              AND LEFT(short_code, 3) = 'sf_'
            ORDER BY id
            LIMIT $2
            `,
            [lastId, BATCH_SIZE]
        );

        if (result.rows.length === 0) {
            break;
        }

        for (const row of result.rows) {
            const encoded = row.short_code.slice(3);

            const id = decodeBase62(encoded);

            const timestamp = id >> 22n;

            const workerId = Number(
                (id >> 12n) & 1023n
            );

            if (
                timestamp < 0n ||
                timestamp > MAX_TIMESTAMP
            ) {
                throw new Error(
                    `Invalid Snowflake ID: ${row.short_code}`
                );
            }

            const previous =
                maxTimestamps.get(workerId) ?? -1n;

            if (timestamp > previous) {
                maxTimestamps.set(
                    workerId,
                    timestamp
                );
            }

            processed++;
        }

        lastId =
            result.rows[result.rows.length - 1].id;

        console.log(`Processed: ${processed}`);
    }

    console.log(
        `Found ${maxTimestamps.size} historical worker IDs`
    );

    const client = await pool.connect();

    try {
        await client.query("BEGIN");

        for (const [workerId, timestamp]
            of maxTimestamps) {

            await client.query(
                `
                INSERT INTO snowflake_worker_state (
                    worker_id,
                    reserved_until
                )
                VALUES ($1, $2)

                ON CONFLICT (worker_id)
                DO UPDATE SET
                    reserved_until = GREATEST(
                        snowflake_worker_state.reserved_until,
                        EXCLUDED.reserved_until
                    ),
                    updated_at = NOW()
                `,
                [workerId, timestamp.toString()]
            );
        }

        await client.query("COMMIT");

    } catch (error) {
        await client.query("ROLLBACK");
        throw error;

    } finally {
        client.release();
    }

    console.table(
        Array.from(maxTimestamps.entries())
            .sort((a, b) => a[0] - b[0])
            .map(([workerId, timestamp]) => ({
                workerId,
                historicalMaxTimestamp:
                    timestamp.toString()
            }))
    );

    console.log({
        processedSnowflakeIds: processed,
        workersMigrated: maxTimestamps.size
    });

    console.log("Snowflake migration completed.");
}

main()
    .catch(error => {
        console.error("Migration failed:", error);
        process.exitCode = 1;
    })
    .finally(async () => {
        await pool.end();
    });
