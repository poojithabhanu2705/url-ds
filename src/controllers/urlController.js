const {
    createShortUrl,
    getOriginalUrl
} = require("../services/urlService");

const PUBLIC_BASE_URL = (
    process.env.PUBLIC_BASE_URL ||
    "http://localhost:3000"
).replace(/\/+$/, "");


// ========================================
// CREATE SHORT URL
// ========================================

async function createUrl(req, res) {
    try {
        const { originalUrl, expiresAt } = req.body;

        // Validate original URL.
        if (!originalUrl || typeof originalUrl !== "string") {
            return res.status(400).json({
                error: "originalUrl is required and must be a string"
            });
        }

        let parsedUrl;

        try {
            parsedUrl = new URL(originalUrl);
        } catch {
            return res.status(400).json({
                error: "Invalid URL"
            });
        }

        if (!["http:", "https:"].includes(parsedUrl.protocol)) {
            return res.status(400).json({
                error: "Only HTTP and HTTPS URLs are supported"
            });
        }

        // Validate expiration date.
        let parsedExpiry = null;

        if (expiresAt !== undefined && expiresAt !== null) {

            parsedExpiry = new Date(expiresAt);

            if (Number.isNaN(parsedExpiry.getTime())) {
                return res.status(400).json({
                    error: "Invalid expiresAt"
                });
            }

            if (parsedExpiry <= new Date()) {
                return res.status(400).json({
                    error: "expiresAt must be in the future"
                });
            }
        }

        // Create URL on its corresponding primary shard.
        const url = await createShortUrl(
            originalUrl,
            parsedExpiry
        );

        // Shard-level write instrumentation.
        res.set(
            "Server-Timing",
            [
                `db;dur=${url.dbQueryMs.toFixed(2)}`,
                `shard;desc="${url.shardIndex}"`,
                `dbsource;desc="PRIMARY"`,
                `dbwrite;desc="1"`
            ].join(", ")
        );

        res.set(
            "X-Shard-Id",
            String(url.shardIndex)
        );

        return res.status(201).json({
            id: url.id,
            shortCode: url.short_code,
            originalUrl: url.original_url,
            shortUrl: `${PUBLIC_BASE_URL}/r/${url.short_code}`,
            createdAt: url.created_at,
            expiresAt: url.expires_at
        });

    } catch (error) {

        console.error("URL creation failed:", error.message);

        return res.status(500).json({
            error: "Internal server error"
        });
    }
}


// ========================================
// REDIRECT SHORT URL
// ========================================

async function redirectUrl(req, res) {
    try {

        const { shortCode } = req.params;

        const url = await getOriginalUrl(shortCode);

        // Database, cache, replication and shard instrumentation.
        const timings = [
            `db;dur=${url.dbQueryMs.toFixed(2)}`,
            `cache;desc="${url.cacheStatus}"`,
            `dbread;desc="${url.dbRead}"`,
            `dbsource;desc="${url.dbSource}"`,
            `primaryreads;desc="${url.primaryReads}"`,
            `replicareads;desc="${url.replicaReads}"`,
            `fallback;desc="${url.fallbackReason}"`,
            `shard;desc="${url.shardIndex}"`
        ];

        if (url.redisQueryMs != null) {
            timings.push(
                `redis;dur=${url.redisQueryMs.toFixed(2)}`
            );
        }

        res.set("Server-Timing", timings.join(", "));

        res.set(
            "X-Shard-Id",
            String(url.shardIndex)
        );

        // URL does not exist.
        if (!url.found) {
            return res.status(404).json({
                error: "Short URL not found"
            });
        }

        // URL has expired.
        if (url.expired) {
            return res.status(410).json({
                error: "Short URL has expired"
            });
        }

        // Successful redirect.
        return res.redirect(302, url.originalUrl);

    } catch (error) {

        console.error("URL redirect failed:", error.message);

        return res.status(503).json({
            error: "URL service temporarily unavailable"
        });
    }
}


module.exports = {
    createUrl,
    redirectUrl
};