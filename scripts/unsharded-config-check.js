require("dotenv").config({
    path: require("node:path").resolve(
        __dirname,
        "../.env"
    )
});

process.env.UNSHARDED_BENCHMARK = "true";
process.env.SHARDING_ENABLED = "false";
process.env.READ_REPLICA_ENABLED = "false";
process.env.CACHE_ENABLED = "false";
process.env.DB_POOL_MAX = "6";

const assert = require("node:assert/strict");

const {
    pool,
    getShardPool,
    getShardIndex,
    connectDB,
    closeDB
} = require("../src/config/db");

async function main() {
    try {
        await connectDB();

        const benchmarkPool = getShardPool(0);

        assert.notEqual(pool, benchmarkPool);

        const authoritative = await pool.query(`
            SELECT current_database() AS database
        `);

        const benchmark = await benchmarkPool.query(`
            SELECT
                current_database() AS database,
                COUNT(*)::integer AS records
            FROM urls
        `);

        assert.equal(
            authoritative.rows[0].database,
            "url_shortener"
        );

        assert.equal(
            benchmark.rows[0].database,
            "url_shortener_unsharded"
        );

        assert.equal(
            benchmark.rows[0].records,
            1396639
        );

        assert.equal(
            getShardIndex("bench0000001"),
            0
        );

        assert.equal(pool.options.max, 1);

        assert.equal(
            benchmarkPool.options.max,
            6
        );

        console.table([
            {
                purpose: "Snowflake coordination",
                database: authoritative.rows[0].database,
                poolMax: pool.options.max
            },
            {
                purpose: "URL storage",
                database: benchmark.rows[0].database,
                poolMax: benchmarkPool.options.max
            }
        ]);

        console.log(
            "Benchmark dataset:",
            benchmark.rows[0].records
        );

        console.log(
            "All configuration checks passed."
        );

    } finally {
        await closeDB();
    }
}

main().catch(error => {
    console.error(error);
    process.exitCode = 1;
});
