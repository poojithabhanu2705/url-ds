const SHARD_COUNT = 3;

function hashShortCode(shortCode) {
    let hash = 2166136261;

    for (let i = 0; i < shortCode.length; i++) {
        hash ^= shortCode.charCodeAt(i);
        hash = Math.imul(hash, 16777619);
    }

    return hash >>> 0;
}

function getShardIndex(shortCode) {
    if (typeof shortCode !== "string" || !shortCode.length) {
        throw new Error("Invalid short code");
    }

    return hashShortCode(shortCode) % SHARD_COUNT;
}

module.exports = {
    SHARD_COUNT,
    hashShortCode,
    getShardIndex
};