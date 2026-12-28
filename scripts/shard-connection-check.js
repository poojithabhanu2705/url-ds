require("dotenv").config({
    path: require("node:path").resolve(__dirname, "../.env")
});

const assert = require("node:assert/strict");

const {
    pool,
    connectDB,
    closeDB,
    getShardPool,
    getReadPool
} = require("../src/config/db");

async function main() {
    try {
        await connectDB();

        const results = [];
        const expectedPorts = [5432, 5434, 5435];

        for (let i = 0; i < 3; i++) {
            const shard = getShardPool(i);

            const result = await shard.query(`
                SELECT
                    current_setting('port')::integer AS port,
                    pg_is_in_recovery() AS recovery,
                    (SELECT COUNT(*) FROM urls) AS records
            `);

            const info = result.rows[0];

            assert.equal(info.port, expectedPorts[i]);
            assert.equal(info.recovery, false);

            results.push({
                shard: i,
                port: info.port,
                records: Number(info.records),
                replica: getReadPool(i) !== null
            });
        }

        assert.equal(getShardPool(0), pool);

        assert.equal(getReadPool(1), null);
        assert.equal(getReadPool(2), null);

        const replica = getReadPool(0);

        assert.ok(
            replica,
            "Shard 0 replica unavailable"
        );

        const result = await replica.query(`
            SELECT
                current_setting('port')::integer AS port,
                pg_is_in_recovery() AS recovery
        `);

        assert.equal(result.rows[0].port, 5433);
        assert.equal(result.rows[0].recovery, true);

        console.table(results);

        console.log(
            "All shard connection tests passed."
        );

    } finally {
        await closeDB();
    }
}

main().catch(error => {
    console.error(error);
    process.exitCode = 1;
});