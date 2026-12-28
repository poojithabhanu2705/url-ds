const { performance } = require("perf_hooks");
const crypto = require("crypto");

const {
    getShardIndex,
    getShardPool
} = require("../config/db");

const { SnowflakeGenerator } = require("../utils/snowflake");
const { encodeBase62 } = require("../utils/base62");

const {
    reserveTimestampWindow
} = require("./timestampReservationService");

const {
    acquireLock,
    releaseLock
} = require("./distributedLockService");

const {
    readUrlFromDatabase
} = require("./databaseReadService");

const {
    getCachedUrl,
    setCachedUrl
} = require("./cacheService");

const inFlightRequests = new Map();

const CACHE_ENABLED =
    process.env.CACHE_ENABLED === "true";

const COALESCING_ENABLED =
    process.env.COALESCING_ENABLED === "true";

const ID_GENERATION_STRATEGY =
    process.env.ID_GENERATION_STRATEGY ?? "random";

const DISTRIBUTED_COALESCING_ENABLED =
    process.env.DISTRIBUTED_COALESCING_ENABLED === "true";

const MAX_LOCK_WAIT_MS = 5500;

const sleep = ms =>
    new Promise(resolve => setTimeout(resolve, ms));

if (!["random", "snowflake"].includes(ID_GENERATION_STRATEGY)) {
    throw new Error("Invalid ID generation strategy");
}

let snowflakeGenerator = null;
let workerLease = null;


// ========================================
// SNOWFLAKE INITIALIZATION
// ========================================

function initializeSnowflake(workerId, lease) {
    if (snowflakeGenerator) {
        throw new Error(
            "Snowflake generator already initialized"
        );
    }

    lease.assertValid();

    workerLease = lease;

    snowflakeGenerator = new SnowflakeGenerator(
        workerId,
        Date.now,
        {
            reserveWindow: reserveTimestampWindow,

            validateLease: () => {
                lease.assertValid();
            }
        }
    );

    console.log(
        `Snowflake initialized with worker ID ${workerId}`
    );
}


// ========================================
// SHORT CODE GENERATION
// ========================================

async function generateShortCode() {
    if (ID_GENERATION_STRATEGY === "snowflake") {
        if (!snowflakeGenerator || !workerLease) {
            throw new Error(
                "Snowflake generator not initialized"
            );
        }

        workerLease.assertValid();

        const id = await snowflakeGenerator.generate();

        workerLease.assertValid();

        return "sf_" + encodeBase62(id);
    }

    return generateRandomShortCode();
}

function generateRandomShortCode(length = 7) {
    return crypto
        .randomBytes(8)
        .toString("base64url")
        .slice(0, length);
}


// ========================================
// URL CREATION — SHARD-AWARE WRITES
// ========================================

async function createShortUrl(originalUrl, expiresAt = null) {

    const MAX_ATTEMPTS =
        ID_GENERATION_STRATEGY === "snowflake" ? 1 : 5;

    const query = `
        INSERT INTO urls (
            short_code,
            original_url,
            expires_at
        )
        VALUES ($1, $2, $3)
        RETURNING
            id,
            short_code,
            original_url,
            created_at,
            expires_at
    `;

    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {

        const shortCode = await generateShortCode();

        // Determine destination using the short code.
        const shardIndex = getShardIndex(shortCode);

        // Select the corresponding primary database.
        const shardPool = getShardPool(shardIndex);

        try {
            const start = performance.now();

            const result = await shardPool.query(query, [
                shortCode,
                originalUrl,
                expiresAt
            ]);

            return {
                ...result.rows[0],
                shardIndex,
                dbQueryMs: performance.now() - start
            };

        } catch (error) {

            if (error.code === "23505") {

                if (ID_GENERATION_STRATEGY === "snowflake") {

                    console.error(
                        "Snowflake uniqueness violation:",
                        shortCode,
                        "Shard:",
                        shardIndex
                    );

                    throw new Error(
                        "Snowflake ID uniqueness violation"
                    );
                }

                console.log(
                    `Short code collision. Retry ${attempt}/${MAX_ATTEMPTS}`
                );

                if (attempt === MAX_ATTEMPTS) {
                    throw new Error(
                        "Unable to generate a unique short code"
                    );
                }

                // Generate another code and recalculate shard.
                continue;
            }

            console.error(
                `Shard ${shardIndex} write failed:`,
                error.message
            );

            throw error;
        }
    }
}


// ========================================
// CACHE LOOKUP
// ========================================

async function lookupCache(shortCode) {

    const start = performance.now();

    const data = await getCachedUrl(shortCode);

    return {
        data,
        duration: performance.now() - start
    };
}


// ========================================
// EXPIRATION CHECK
// ========================================

function isExpired(expiresAt) {

    return Boolean(
        expiresAt &&
        new Date(expiresAt).getTime() <= Date.now()
    );
}


// ========================================
// DATABASE READ — SHARD-AWARE ROUTING
// ========================================

async function fetchFromDatabase(shortCode) {

    const result = await readUrlFromDatabase(shortCode);

    if (!result.row) {
        return {
            ...result,
            data: null
        };
    }

    const url = result.row;

    const expiresAt = url.expires_at
        ? new Date(url.expires_at).toISOString()
        : null;

    const data = {
        originalUrl: url.original_url,
        expiresAt
    };

    // Populate Redis only for valid, non-expired URLs.
    if (CACHE_ENABLED && !isExpired(expiresAt)) {

        let ttl = 300;

        if (expiresAt) {

            const remainingSeconds = Math.floor(
                (
                    new Date(expiresAt).getTime() -
                    Date.now()
                ) / 1000
            );

            ttl = Math.min(ttl, remainingSeconds);
        }

        if (ttl > 0) {
            await setCachedUrl(shortCode, data, ttl);
        }
    }

    return {
        ...result,
        data
    };
}


// ========================================
// DISTRIBUTED REQUEST COALESCING
// ========================================

async function distributedFetch(shortCode) {

    const deadline =
        performance.now() + MAX_LOCK_WAIT_MS;

    let redisQueryMs = 0;

    async function checkCache() {

        const cached = await lookupCache(shortCode);

        redisQueryMs += cached.duration;

        return cached.data;
    }

    async function fetchDB() {

        const result = await fetchFromDatabase(shortCode);

        return {
            ...result,
            secondRedisQueryMs: redisQueryMs,
            cacheStatus: "MISS"
        };
    }

    function cachedResponse(data, status) {

        return {
            data,
            dbQueryMs: 0,
            dbRead: 0,
            primaryReads: 0,
            replicaReads: 0,
            dbSource: "NONE",
            fallbackReason: "NONE",
            secondRedisQueryMs: redisQueryMs,
            cacheStatus: status
        };
    }

    while (performance.now() < deadline) {

        const lockStart = performance.now();

        const lock = await acquireLock(shortCode);

        redisQueryMs += performance.now() - lockStart;

        // Redis unavailable: local coalescing remains active.
        if (lock.status === "UNAVAILABLE") {
            return fetchDB();
        }

        // This backend acquired the distributed lock.
        if (lock.status === "ACQUIRED") {

            try {

                // Double-check cache after acquiring lock.
                const cached = await checkCache();

                if (cached) {
                    return cachedResponse(cached, "HIT");
                }

                return await fetchDB();

            } finally {

                await releaseLock(lock);
            }
        }

        // Another backend owns the lock.
        const jitter = 10 + Math.floor(Math.random() * 11);

        await sleep(jitter);

        const cached = await checkCache();

        if (cached) {

            return cachedResponse(
                cached,
                "DISTRIBUTED_COALESCED"
            );
        }
    }

    // Final cache check before database fallback.
    const cached = await checkCache();

    if (cached) {

        return cachedResponse(
            cached,
            "DISTRIBUTED_COALESCED"
        );
    }

    // Availability over perfect coalescing.
    return fetchDB();
}


// ========================================
// LOCAL REQUEST COALESCING
// ========================================

async function coalesceRequest(shortCode, fetchFunction) {

    if (inFlightRequests.has(shortCode)) {

        return {
            result: await inFlightRequests.get(shortCode),
            coalesced: true
        };
    }

    const promise = Promise.resolve().then(fetchFunction);

    inFlightRequests.set(shortCode, promise);

    try {

        return {
            result: await promise,
            coalesced: false
        };

    } finally {

        inFlightRequests.delete(shortCode);
    }
}


// ========================================
// RESPONSE AND INSTRUMENTATION
// ========================================

function buildResponse(
    shortCode,
    data,
    cacheStatus,
    dbQueryMs,
    redisQueryMs,
    dbRead,
    dbMetrics = {}
) {

    return {
        found: data !== null,

        expired: data
            ? isExpired(data.expiresAt)
            : false,

        originalUrl: data?.originalUrl ?? null,

        // Logical shard ownership, even for cache hits.
        shardIndex:
            dbMetrics.shardIndex ??
            getShardIndex(shortCode),

        cacheStatus,

        cacheHit: cacheStatus === "HIT",

        dbQueryMs,

        redisQueryMs,

        dbRead,

        primaryReads: dbMetrics.primaryReads ?? 0,

        replicaReads: dbMetrics.replicaReads ?? 0,

        dbSource: dbMetrics.dbSource ?? "NONE",

        fallbackReason: dbMetrics.fallbackReason ?? "NONE"
    };
}


// ========================================
// MAIN REDIRECT SERVICE
// ========================================

async function getOriginalUrl(shortCode) {

    // 1. Database-only mode.
    if (!CACHE_ENABLED) {

        const result = await fetchFromDatabase(shortCode);

        return buildResponse(
            shortCode,
            result.data,
            "DISABLED",
            result.dbQueryMs,
            null,
            result.dbRead,
            result
        );
    }

    // 2. Initial Redis lookup.
    const cached = await lookupCache(shortCode);

    let redisQueryMs = cached.duration;

    if (cached.data) {

        return buildResponse(
            shortCode,
            cached.data,
            "HIT",
            0,
            redisQueryMs,
            0
        );
    }

    // 3. Redis enabled, coalescing disabled.
    if (!COALESCING_ENABLED) {

        const result = await fetchFromDatabase(shortCode);

        return buildResponse(
            shortCode,
            result.data,
            "MISS",
            result.dbQueryMs,
            redisQueryMs,
            result.dbRead,
            result
        );
    }

    // 4. Local and optional distributed coalescing.
    const { result, coalesced } = await coalesceRequest(

        shortCode,

        async () => {

            // Distributed coalescing enabled.
            if (DISTRIBUTED_COALESCING_ENABLED) {

                return distributedFetch(shortCode);
            }

            // Local coalescing only.
            const secondLookup = await lookupCache(shortCode);

            if (secondLookup.data) {

                return {
                    data: secondLookup.data,
                    dbQueryMs: 0,
                    dbRead: 0,
                    primaryReads: 0,
                    replicaReads: 0,
                    dbSource: "NONE",
                    fallbackReason: "NONE",
                    secondRedisQueryMs: secondLookup.duration,
                    cacheStatus: "HIT"
                };
            }

            const dbResult = await fetchFromDatabase(shortCode);

            return {
                ...dbResult,
                secondRedisQueryMs: secondLookup.duration,
                cacheStatus: "MISS"
            };
        }
    );

    // 5. Requests that reused an existing local promise.
    if (coalesced) {

        return buildResponse(
            shortCode,
            result.data,
            "COALESCED",
            0,
            redisQueryMs,
            0
        );
    }

    // 6. Request that initiated the shared operation.
    redisQueryMs += result.secondRedisQueryMs;

    return buildResponse(
        shortCode,
        result.data,
        result.cacheStatus,
        result.dbQueryMs,
        redisQueryMs,
        result.dbRead,
        result
    );
}


module.exports = {
    createShortUrl,
    getOriginalUrl,
    initializeSnowflake
};