const { test } = require("node:test");
const assert = require("node:assert/strict");

const { SnowflakeGenerator } = require("../src/utils/snowflake");

const {
    encodeBase62,
    decodeBase62
} = require("../src/utils/base62");

const EPOCH = 1767225600000;

// 1. Sequential generation
test("Sequential IDs are strictly increasing", async () => {
    const generator = new SnowflakeGenerator(0);

    let previous = -1n;

    for (let i = 0; i < 10000; i++) {
        const id = await generator.generate();

        assert.ok(id > previous);

        previous = id;
    }
});

// 2. High-volume generation
test("100,000 IDs contain no duplicates", async () => {
    const generator = new SnowflakeGenerator(0);
    const ids = new Set();

    for (let i = 0; i < 100000; i++) {
        const id = await generator.generate();

        assert.ok(!ids.has(id));
        ids.add(id);
    }

    assert.equal(ids.size, 100000);
});

// 3. Concurrent generation
test("Concurrent requests generate unique IDs", async () => {
    const generator = new SnowflakeGenerator(0);

    const ids = await Promise.all(
        Array.from(
            { length: 10000 },
            () => generator.generate()
        )
    );

    assert.equal(new Set(ids).size, 10000);
});

// 4. Multiple workers
test("Different workers generate unique IDs", async () => {
    const clock = () => EPOCH + 1000;

    const generators = Array.from(
        { length: 10 },
        (_, i) => new SnowflakeGenerator(i, clock)
    );

    const ids = new Set();

    for (const generator of generators) {
        for (let i = 0; i < 1000; i++) {
            const id = await generator.generate();

            assert.ok(!ids.has(id));
            ids.add(id);
        }
    }

    assert.equal(ids.size, 10000);
});

// 5. Sequence overflow
test("Sequence overflow waits for next millisecond", async () => {
    let now = EPOCH + 1000;

    const generator = new SnowflakeGenerator(
        0,
        () => now
    );

    const ids = new Set();

    for (let i = 0; i < 4096; i++) {
        ids.add(await generator.generate());
    }

    assert.equal(ids.size, 4096);

    let resolved = false;

    const pending = generator.generate().then(id => {
        resolved = true;
        return id;
    });

    await new Promise(resolve => setTimeout(resolve, 10));

    assert.equal(resolved, false);

    now++;

    const nextId = await pending;

    assert.ok(!ids.has(nextId));
    assert.equal(nextId & 4095n, 0n);
});

// 6. Clock rollback
test("Clock rollback is rejected", async () => {
    let now = EPOCH + 1000;

    const generator = new SnowflakeGenerator(
        0,
        () => now
    );

    await generator.generate();

    now -= 100;

    await assert.rejects(
        generator.generate(),
        /Clock moved backwards/
    );
});

// 7. Invalid worker IDs
test("Invalid worker IDs are rejected", () => {
    const invalidIds = [
        -1, 1024, 1.5, NaN, Infinity, "1"
    ];

    for (const id of invalidIds) {
        assert.throws(
            () => new SnowflakeGenerator(id),
            /Invalid worker ID/
        );
    }
});

// 8. Worker ID boundaries
test("Minimum and maximum worker IDs are accepted", () => {
    assert.doesNotThrow(
        () => new SnowflakeGenerator(0)
    );

    assert.doesNotThrow(
        () => new SnowflakeGenerator(1023)
    );
});

// 9. Base62 round-trip
test("Base62 encoding and decoding preserve IDs", async () => {
    const generator = new SnowflakeGenerator(0);

    for (let i = 0; i < 10000; i++) {
        const id = await generator.generate();

        const encoded = encodeBase62(id);
        const decoded = decodeBase62(encoded);

        assert.equal(decoded, id);
    }
});

// 10. Base62 boundary values
test("Base62 handles boundary values", () => {
    const values = [
        0n,
        1n,
        61n,
        62n,
        63n,
        (1n << 53n) - 1n,
        (1n << 63n) - 1n
    ];

    for (const value of values) {
        assert.equal(
            decodeBase62(encodeBase62(value)),
            value
        );
    }
});

// 11. Invalid Base62 inputs
test("Invalid Base62 inputs are rejected", () => {
    assert.throws(() => encodeBase62(-1n));
    assert.throws(() => encodeBase62(123));

    assert.throws(() => decodeBase62(""));
    assert.throws(() => decodeBase62("abc!"));
    assert.throws(() => decodeBase62("abc/"));
});

// 12. Demonstrate duplicate worker ID risk
test("Duplicate worker IDs can cause collisions", async () => {
    const clock = () => EPOCH + 1000;

    const workerA = new SnowflakeGenerator(0, clock);
    const workerB = new SnowflakeGenerator(0, clock);

    const idA = await workerA.generate();
    const idB = await workerB.generate();

    assert.equal(idA, idB);
});

// 13. Timestamp boundaries
test("Out-of-range timestamps are rejected", async () => {
    const beforeEpoch = new SnowflakeGenerator(
        0,
        () => EPOCH - 1
    );

    const afterLimit = new SnowflakeGenerator(
        0,
        () => EPOCH + 2 ** 41
    );

    await assert.rejects(
        beforeEpoch.generate(),
        /Timestamp out of range/
    );

    await assert.rejects(
        afterLimit.generate(),
        /Timestamp out of range/
    );
});