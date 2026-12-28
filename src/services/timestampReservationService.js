const { pool } = require("../config/db");

const EPOCH = 1767225600000n;
const WINDOW_MS = 10000n;
const MAX_TIMESTAMP = (1n << 41n) - 1n;

async function reserveTimestampWindow(workerId) {
    if (
        !Number.isInteger(workerId) ||
        workerId < 0 ||
        workerId > 1023
    ) {
        throw new Error("Invalid worker ID");
    }

    const now = BigInt(Date.now()) - EPOCH;

    if (now < 0n || now + WINDOW_MS - 1n > MAX_TIMESTAMP) {
        throw new Error("Timestamp out of range");
    }

    const query = `
        INSERT INTO snowflake_worker_state (
            worker_id,
            reserved_until
        )
        VALUES (
            $1,
            $2::BIGINT + $3::BIGINT - 1
        )

        ON CONFLICT (worker_id)
        DO UPDATE SET
            reserved_until = GREATEST(
                snowflake_worker_state.reserved_until + 1,
                $2::BIGINT
            ) + $3::BIGINT - 1,

            updated_at = NOW()

        RETURNING
            reserved_until - $3::BIGINT + 1 AS window_start,
            reserved_until AS window_end
    `;

    const result = await pool.query(query, [
        workerId,
        now.toString(),
        WINDOW_MS.toString()
    ]);

    const row = result.rows[0];

    const window = {
        start: BigInt(row.window_start),
        end: BigInt(row.window_end)
    };

    if (window.end > MAX_TIMESTAMP) {
        throw new Error("Snowflake timestamp capacity exhausted");
    }

    return window;
}

module.exports = {
    reserveTimestampWindow
};
