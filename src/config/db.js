const { Pool } = require("pg");

const {
    getShardIndex: calculateShardIndex
} = require("../utils/shardRouter");

const SHARDING_ENABLED =
    process.env.SHARDING_ENABLED === "true";

const READ_REPLICA_ENABLED =
    process.env.READ_REPLICA_ENABLED === "true";

const UNSHARDED_BENCHMARK =
    process.env.UNSHARDED_BENCHMARK === "true";


// ========================================
// CONFIGURATION SAFETY
// ========================================

if (
    UNSHARDED_BENCHMARK &&
    (
        SHARDING_ENABLED ||
        READ_REPLICA_ENABLED ||
        process.env.CACHE_ENABLED === "true"
    )
) {
    throw new Error(
        "Unsharded benchmark requires sharding, replica and cache disabled"
    );
}


// ========================================
// CONNECTION POOL FACTORY
// ========================================

function createPrimaryPool(connectionString, name, max) {
    if (!connectionString) {
        throw new Error(`${name} database URL is required`);
    }

    const dbPool = new Pool({
        connectionString,
        max,
        idleTimeoutMillis: 30000,
        connectionTimeoutMillis: 5000
    });

    dbPool.on("error", error => {
        console.error(
            `${name} PostgreSQL error:`,
            error.message
        );
    });

    return dbPool;
}


// ========================================
// AUTHORITATIVE PRIMARY
// ========================================

// Always points to the original database.
// Snowflake reservations continue using this pool.

const pool = createPrimaryPool(
    process.env.DATABASE_URL,
    "Authoritative primary",
    UNSHARDED_BENCHMARK
        ? 1
        : Number(process.env.DB_POOL_MAX || 10)
);


// ========================================
// URL STORAGE POOLS
// ========================================

let urlPrimaryPool = pool;

if (UNSHARDED_BENCHMARK) {

    const benchmarkUrl = new URL(
        process.env.DATABASE_URL
    );

    benchmarkUrl.pathname =
        "/url_shortener_unsharded";

    urlPrimaryPool = createPrimaryPool(
        benchmarkUrl.toString(),
        "Unsharded benchmark database",
        Number(process.env.DB_POOL_MAX || 6)
    );
}

const shardPools = [urlPrimaryPool];

if (SHARDING_ENABLED) {
    shardPools.push(
        createPrimaryPool(
            process.env.SHARD_1_DATABASE_URL,
            "Shard 1",
            Number(process.env.SHARD_POOL_MAX || 5)
        ),

        createPrimaryPool(
            process.env.SHARD_2_DATABASE_URL,
            "Shard 2",
            Number(process.env.SHARD_POOL_MAX || 5)
        )
    );
}


// ========================================
// READ REPLICA
// ========================================

let readPool = null;

if (READ_REPLICA_ENABLED) {
    if (!process.env.REPLICA_DATABASE_URL) {
        throw new Error(
            "REPLICA_DATABASE_URL is required"
        );
    }

    readPool = new Pool({
        connectionString:
            process.env.REPLICA_DATABASE_URL,

        max: Number(process.env.REPLICA_POOL_MAX || 5),

        idleTimeoutMillis: 30000,
        connectionTimeoutMillis: 2000,
        statement_timeout: 2000,
        query_timeout: 3000
    });

    readPool.on("error", error => {
        console.error(
            "Replica PostgreSQL error:",
            error.message
        );
    });
}


// ========================================
// SHARD ROUTING
// ========================================

function getShardIndex(shortCode) {
    if (!SHARDING_ENABLED) {
        return 0;
    }

    return calculateShardIndex(shortCode);
}

function getShardPool(shardIndex) {
    const selectedPool = shardPools[shardIndex];

    if (!selectedPool) {
        throw new Error(
            `Invalid or unavailable shard: ${shardIndex}`
        );
    }

    return selectedPool;
}

function getReadPool(shardIndex = 0) {
    return shardIndex === 0 ? readPool : null;
}


// ========================================
// DATABASE IDENTITY VERIFICATION
// ========================================

async function verifyDatabase(
    dbPool,
    expectedPort,
    expectedRecovery,
    expectedDatabase = "url_shortener"
) {
    const result = await dbPool.query(`
        SELECT
            current_database() AS database,
            current_setting('port')::integer AS port,
            pg_is_in_recovery() AS recovery
    `);

    const info = result.rows[0];

    if (
        info.database !== expectedDatabase ||
        info.port !== expectedPort ||
        info.recovery !== expectedRecovery
    ) {
        throw new Error(
            `Unexpected database identity: ${JSON.stringify(info)}`
        );
    }

    return info;
}


// ========================================
// DATABASE STARTUP
// ========================================

async function connectDB() {
    const expectedPorts = [5432, 5434, 5435];

    console.log(
        "Sharding enabled:",
        SHARDING_ENABLED
    );

    console.log(
        "Unsharded benchmark mode:",
        UNSHARDED_BENCHMARK
    );

    if (UNSHARDED_BENCHMARK) {

        await verifyDatabase(
            pool,
            5432,
            false,
            "url_shortener"
        );

        // Verify authoritative Snowflake state exists.
        await pool.query(`
            SELECT worker_id
            FROM snowflake_worker_state
            LIMIT 1
        `);

        console.log(
            "Snowflake coordination database verified"
        );

        console.log(
            "Snowflake pool max:",
            pool.options.max
        );
    }

    for (let i = 0; i < shardPools.length; i++) {

        const expectedDatabase =
            UNSHARDED_BENCHMARK
                ? "url_shortener_unsharded"
                : "url_shortener";

        await verifyDatabase(
            shardPools[i],
            expectedPorts[i],
            false,
            expectedDatabase
        );

        console.log(
            `Shard ${i} connected to ${expectedDatabase}` +
            ` on port ${expectedPorts[i]}`
        );

        console.log(
            `Shard ${i} pool max:`,
            shardPools[i].options.max
        );
    }

    if (readPool) {
        try {
            await verifyDatabase(
                readPool,
                5433,
                true
            );

            console.log(
                "Shard 0 read replica connected"
            );

            console.log(
                "Replica pool max:",
                readPool.options.max
            );

        } catch (error) {
            console.error(
                "Replica verification failed:",
                error.message
            );

            await readPool.end();

            readPool = null;

            console.log(
                "Using Shard 0 primary for reads until restart"
            );
        }
    } else {
        console.log("Read replica disabled");
    }
}


// ========================================
// GRACEFUL SHUTDOWN
// ========================================

async function closeDB() {

    // Set prevents closing the same pool twice.
    const pools = new Set([
        pool,
        ...shardPools
    ]);

    if (readPool) {
        pools.add(readPool);
    }

    await Promise.all(
        [...pools].map(dbPool => dbPool.end())
    );
}


module.exports = {
    pool,
    getShardIndex,
    getShardPool,
    getReadPool,
    connectDB,
    closeDB
};