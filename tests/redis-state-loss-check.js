require("dotenv").config();

const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

const { pool } = require("../src/config/db");

const {
    redisClient,
    connectRedis
} = require("../src/config/redis");

const {
    reserveTimestampWindow
} = require("../src/services/timestampReservationService");

const {
    SnowflakeGenerator
} = require("../src/utils/snowflake");

const EPOCH = 1767225600000;
const WORKER_ID = 1022;

async function main() {
    await connectRedis();

    const key = `test:snowflake:state-loss:${randomUUID()}`;

    const tokenA = randomUUID();
    const tokenB = randomUUID();

    try {
        await redisClient.set(
            key,
            tokenA,
            { NX: true, PX: 30000 }
        );

        const windowA =
            await reserveTimestampWindow(WORKER_ID);

        console.log("Owner A reserved:", windowA);

        // Simulate Redis losing the ownership record.
        await redisClient.del(key);

        const acquired = await redisClient.set(
            key,
            tokenB,
            { NX: true, PX: 30000 }
        );

        assert.equal(acquired, "OK");

        console.log("Owner B acquired the same worker ID");

        const windowB =
            await reserveTimestampWindow(WORKER_ID);

        console.log("Owner B reserved:", windowB);

        assert.ok(windowB.start > windowA.end);

        console.log("PASS: Timestamp windows do not overlap");

        // Inject clocks to test both reserved ranges
        // without waiting for real time to advance.

        const generatorA = new SnowflakeGenerator(
            WORKER_ID,
            () => EPOCH + Number(windowA.end),
            {
                reserveWindow: async () => windowA
            }
        );

        const generatorB = new SnowflakeGenerator(
            WORKER_ID,
            () => EPOCH + Number(windowB.start),
            {
                reserveWindow: async () => windowB
            }
        );

        const ids = await Promise.all([
            ...Array.from(
                { length: 1000 },
                () => generatorA.generate()
            ),
            ...Array.from(
                { length: 1000 },
                () => generatorB.generate()
            )
        ]);

        assert.equal(new Set(ids).size, 2000);

        assert.equal(
            await redisClient.get(key),
            tokenB
        );

        console.log({
            generatedIds: ids.length,
            uniqueIds: new Set(ids).size,
            duplicates: 0
        });

        console.log("PASS: Redis state loss simulation");

    } finally {
        await redisClient.del(key);
    }
}

main()
    .catch(error => {
        console.error(error);
        process.exitCode = 1;
    })
    .finally(async () => {
        await pool.end();

        if (redisClient.isOpen) {
            await redisClient.close();
        }
    });

