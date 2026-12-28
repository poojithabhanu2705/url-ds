const EPOCH = 1767225600000n;

const WORKER_BITS = 10n;
const SEQUENCE_BITS = 12n;
const TIMESTAMP_BITS = 41n;

const MAX_WORKER_ID = (1n << WORKER_BITS) - 1n;
const MAX_SEQUENCE = (1n << SEQUENCE_BITS) - 1n;
const MAX_TIMESTAMP = (1n << TIMESTAMP_BITS) - 1n;

const WORKER_SHIFT = SEQUENCE_BITS;
const TIMESTAMP_SHIFT = WORKER_BITS + SEQUENCE_BITS;

const MAX_WINDOW_WAIT_MS = 15000n;

class SnowflakeGenerator {
    constructor(workerId, clock = Date.now, options = {}) {
        if (
            !Number.isInteger(workerId) ||
            workerId < 0 ||
            workerId > Number(MAX_WORKER_ID)
        ) {
            throw new Error("Invalid worker ID");
        }

        this.workerId = BigInt(workerId);
        this.sequence = 0n;
        this.lastTimestamp = -1n;
        this.clock = clock;

        this.reserveWindow =
            options.reserveWindow ?? null;

        this.validateLease =
            options.validateLease ?? (() => {});

        this.window = null;
        this.reservationPromise = null;
    }

    getTimestamp() {
        const timestamp = BigInt(this.clock()) - EPOCH;

        if (timestamp < 0n || timestamp > MAX_TIMESTAMP) {
            throw new Error("Timestamp out of range");
        }

        return timestamp;
    }

    async ensureTimestampWindow(timestamp) {
        if (!this.reserveWindow) return;

        if (
            this.window &&
            timestamp <= this.window.end
        ) {
            return;
        }

        if (!this.reservationPromise) {
            this.reservationPromise = Promise.resolve()
                .then(async () => {
                    this.validateLease();

                    const window = await this.reserveWindow(
                        Number(this.workerId)
                    );

                    this.validateLease();

                    if (
                        window.start < 0n ||
                        window.end < window.start ||
                        window.end > MAX_TIMESTAMP
                    ) {
                        throw new Error(
                            "Invalid timestamp reservation"
                        );
                    }

                    this.window = window;
                })
                .finally(() => {
                    this.reservationPromise = null;
                });
        }

        await this.reservationPromise;
    }

    async generate() {
        while (true) {
            this.validateLease();

            let timestamp = this.getTimestamp();

            if (timestamp < this.lastTimestamp) {
                throw new Error("Clock moved backwards");
            }

            if (this.reserveWindow) {
                await this.ensureTimestampWindow(timestamp);

                this.validateLease();

                timestamp = this.getTimestamp();

                if (timestamp < this.lastTimestamp) {
                    throw new Error("Clock moved backwards");
                }

                if (timestamp < this.window.start) {
                    const waitMs =
                        this.window.start - timestamp;

                    if (waitMs > MAX_WINDOW_WAIT_MS) {
                        throw new Error(
                            "Clock behind reserved timestamp window"
                        );
                    }

                    await new Promise(resolve =>
                        setTimeout(
                            resolve,
                            Number(
                                waitMs > 100n ? 100n : waitMs
                            )
                        )
                    );

                    continue;
                }

                if (timestamp > this.window.end) {
                    continue;
                }
            }

            this.validateLease();

            if (timestamp === this.lastTimestamp) {
                if (this.sequence === MAX_SEQUENCE) {
                    await new Promise(resolve =>
                        setTimeout(resolve, 1)
                    );

                    continue;
                }

                this.sequence++;

            } else {
                this.sequence = 0n;
            }

            this.lastTimestamp = timestamp;

            return (
                (timestamp << TIMESTAMP_SHIFT) |
                (this.workerId << WORKER_SHIFT) |
                this.sequence
            );
        }
    }
}

module.exports = { SnowflakeGenerator };