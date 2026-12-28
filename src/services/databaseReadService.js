const { performance } = require("node:perf_hooks");

const {
    getShardIndex,
    getShardPool,
    getReadPool
} = require("../config/db");

async function readUrlFromDatabase(shortCode) {
    const query = `
        SELECT original_url, expires_at
        FROM urls
        WHERE short_code = $1
    `;

    const start = performance.now();

    // Determine which shard owns this short code
    const shardIndex = getShardIndex(shortCode);

    const primary = getShardPool(shardIndex);

    const replica = getReadPool(shardIndex);

    let primaryReads = 0;
    let replicaReads = 0;
    let fallbackReason = "NONE";

    // Replica-first routing only for Shard 0
    if (replica) {
        try {
            replicaReads++;

            const result = await replica.query(
                query,
                [shortCode]
            );

            if (result.rows.length > 0) {
                return {
                    row: result.rows[0],

                    shardIndex,

                    dbQueryMs:
                        performance.now() - start,

                    dbRead: replicaReads,

                    primaryReads,
                    replicaReads,

                    dbSource: "REPLICA",
                    fallbackReason
                };
            }

            fallbackReason = "REPLICA_MISS";

        } catch (error) {
            fallbackReason = "REPLICA_ERROR";

            console.error(
                `Shard ${shardIndex} replica read failed:`,
                error.message
            );
        }
    }

    // Read from the selected shard's primary
    primaryReads++;

    const result = await primary.query(
        query,
        [shortCode]
    );

    return {
        row: result.rows[0] ?? null,

        shardIndex,

        dbQueryMs: performance.now() - start,

        dbRead: primaryReads + replicaReads,

        primaryReads,
        replicaReads,

        dbSource: "PRIMARY",
        fallbackReason
    };
}

module.exports = {
    readUrlFromDatabase
};