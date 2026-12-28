const { randomUUID } = require("node:crypto");
const { performance } = require("node:perf_hooks");
const { redisClient } = require("../config/redis");

const MAX_WORKERS = 1024;
const LEASE_MS = 30000;
const RENEW_INTERVAL_MS = 10000;
const SAFETY_MARGIN_MS = 2000;

const RENEW_SCRIPT = `
    if redis.call("GET", KEYS[1]) == ARGV[1] then
        return redis.call("PEXPIRE", KEYS[1], ARGV[2])
    end
    return 0
`;

const RELEASE_SCRIPT = `
    if redis.call("GET", KEYS[1]) == ARGV[1] then
        return redis.call("DEL", KEYS[1])
    end
    return 0
`;

class WorkerIdService {
    constructor(client = redisClient) {
        this.client = client;
        this.token = randomUUID();
        this.workerId = null;
        this.key = null;
        this.validUntil = 0;
        this.active = false;
        this.timer = null;
        this.renewing = false;
    }

    async acquire() {
        if (this.workerId !== null) {
            throw new Error("Worker already allocated");
        }

        if (!this.client.isReady) {
            throw new Error("Redis coordinator unavailable");
        }

        for (let id = 0; id < MAX_WORKERS; id++) {
            const key = `snowflake:worker:${id}`;
            const startedAt = performance.now();

            const result = await this.client.set(
                key,
                this.token,
                {
                    NX: true,
                    PX: LEASE_MS
                }
            );

            if (result === "OK") {
                this.workerId = id;
                this.key = key;

                this.validUntil =
                    startedAt + LEASE_MS - SAFETY_MARGIN_MS;

                this.active = true;
                this.assertValid();

                console.log(`Acquired worker ID: ${id}`);

                return id;
            }
        }

        throw new Error("No available Snowflake worker IDs");
    }

    assertValid() {
        if (
            !this.active ||
            !this.client.isReady ||
            performance.now() >= this.validUntil
        ) {
            this.invalidate();

            throw new Error(
                "Snowflake worker lease unavailable"
            );
        }
    }

    invalidate() {
        this.active = false;
        this.validUntil = 0;

        if (this.timer) {
            clearInterval(this.timer);
            this.timer = null;
        }
    }

    async renew() {
        if (this.renewing || !this.active) return;

        this.renewing = true;

        try {
            this.assertValid();

            const startedAt = performance.now();

            const result = await this.client.eval(
                RENEW_SCRIPT,
                {
                    keys: [this.key],
                    arguments: [
                        this.token,
                        String(LEASE_MS)
                    ]
                }
            );

            if (
                Number(result) !== 1 ||
                !this.active ||
                performance.now() >= this.validUntil
            ) {
                throw new Error("Worker lease lost");
            }

            this.validUntil =
                startedAt + LEASE_MS - SAFETY_MARGIN_MS;

            this.assertValid();

        } catch (error) {
            this.invalidate();

            console.error(
                "Worker lease renewal failed:",
                error.message
            );

            throw error;

        } finally {
            this.renewing = false;
        }
    }

    startRenewal(onLeaseLost) {
        this.assertValid();

        if (this.timer) return;

        this.timer = setInterval(() => {
            this.renew().catch(onLeaseLost);
        }, RENEW_INTERVAL_MS);

        this.timer.unref();
    }

    async release() {
        this.invalidate();

        if (!this.key || !this.client.isReady) {
            return false;
        }

        const result = await this.client.eval(
            RELEASE_SCRIPT,
            {
                keys: [this.key],
                arguments: [this.token]
            }
        );

        console.log(
            `Released worker ID: ${this.workerId}`
        );

        return Number(result) === 1;
    }
}

module.exports = { WorkerIdService };