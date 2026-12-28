const assert = require("node:assert/strict");

const {
    SHARD_COUNT,
    getShardIndex
} = require("../shardRouter");

const TOTAL = 1000000;

const counts = Array(SHARD_COUNT).fill(0);

console.log("Testing deterministic shard routing...");

for (let i = 1; i <= TOTAL; i++) {
    const shortCode =
        "bench" + String(i).padStart(7, "0");

    const shard = getShardIndex(shortCode);

    assert.ok(shard >= 0 && shard < SHARD_COUNT);

    assert.equal(
        shard,
        getShardIndex(shortCode)
    );

    counts[shard]++;
}

const expected = TOTAL / SHARD_COUNT;

const results = counts.map((count, shard) => ({
    shard,
    port: [5432, 5434, 5435][shard],
    records: count,
    percentage:
        ((count / TOTAL) * 100).toFixed(4) + "%",
    deviation:
        (((count - expected) / expected) * 100)
            .toFixed(4) + "%"
}));

console.table(results);

assert.equal(
    counts.reduce((sum, count) => sum + count, 0),
    TOTAL
);

for (const count of counts) {
    assert.ok(
        Math.abs(count - expected) / expected < 0.01,
        "Shard distribution deviation exceeds 1%"
    );
}

assert.throws(() => getShardIndex(""));
assert.throws(() => getShardIndex(null));

console.log("All shard routing tests passed.");
