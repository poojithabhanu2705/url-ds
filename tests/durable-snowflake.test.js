const test = require("node:test");
const assert = require("node:assert/strict");

const {
    SnowflakeGenerator
} = require("../src/utils/snowflake");

const EPOCH = 1767225600000;

test("Rejects clock rollback across generator restarts", async () => {
    let now = EPOCH + 50000;

    const oldGenerator = new SnowflakeGenerator(
        3,
        () => now,
        {
            reserveWindow: async () => ({
                start: 50000n,
                end: 59999n
            })
        }
    );

    const oldId = await oldGenerator.generate();

    assert.equal(oldId >> 22n, 50000n);

    // Simulate restart with a significantly older clock.
    now = EPOCH + 40000;

    const newGenerator = new SnowflakeGenerator(
        3,
        () => now,
        {
            reserveWindow: async () => ({
                start: 60000n,
                end: 69999n
            })
        }
    );

    await assert.rejects(
        () => newGenerator.generate(),
        /Clock behind reserved timestamp window/
    );

    // Clock catches up.
    now = EPOCH + 60000;

    const newId = await newGenerator.generate();

    assert.equal(newId >> 22n, 60000n);
    assert.ok(newId > oldId);
});

test("Coalesces concurrent timestamp reservations", async () => {
    let reservationCalls = 0;

    const generator = new SnowflakeGenerator(
        3,
        () => EPOCH + 50000,
        {
            reserveWindow: async () => {
                reservationCalls++;

                await new Promise(resolve =>
                    setTimeout(resolve, 50)
                );

                return {
                    start: 50000n,
                    end: 59999n
                };
            }
        }
    );

    const ids = await Promise.all(
        Array.from(
            { length: 1000 },
            () => generator.generate()
        )
    );

    assert.equal(reservationCalls, 1);
    assert.equal(new Set(ids).size, 1000);
});

test("Reserves a new window when current window expires", async () => {
    let now = EPOCH + 50000;
    let reservationCalls = 0;

    const generator = new SnowflakeGenerator(
        3,
        () => now,
        {
            reserveWindow: async () => {
                reservationCalls++;

                const start = BigInt(now - EPOCH);

                return {
                    start,
                    end: start + 9999n
                };
            }
        }
    );

    const first = await generator.generate();

    now = EPOCH + 60000;

    const second = await generator.generate();

    assert.equal(reservationCalls, 2);
    assert.ok(second > first);
});

test("Rejects generation if reservation fails", async () => {
    const generator = new SnowflakeGenerator(
        3,
        () => EPOCH + 50000,
        {
            reserveWindow: async () => {
                throw new Error("Database unavailable");
            }
        }
    );

    await assert.rejects(
        () => generator.generate(),
        /Database unavailable/
    );
});

test("Rejects generation if lease is lost during reservation", async () => {
    let leaseValid = true;

    const generator = new SnowflakeGenerator(
        3,
        () => EPOCH + 50000,
        {
            validateLease: () => {
                if (!leaseValid) {
                    throw new Error("Lease lost");
                }
            },

            reserveWindow: async () => {
                leaseValid = false;

                return {
                    start: 50000n,
                    end: 59999n
                };
            }
        }
    );

    await assert.rejects(
        () => generator.generate(),
        /Lease lost/
    );
});
