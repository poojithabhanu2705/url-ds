require("dotenv").config();

const app = require("./app");

const {
    connectDB,
    closeDB
} = require("./config/db");

const {
    redisClient,
    connectRedis
} = require("./config/redis");

const {
    WorkerIdService
} = require("./services/workerIdService");

const {
    initializeSnowflake
} = require("./services/urlService");

const PORT = Number(process.env.PORT || 3000);

const INSTANCE_ID =
    process.env.INSTANCE_ID || `instance-${PORT}`;

const USE_SNOWFLAKE =
    process.env.ID_GENERATION_STRATEGY === "snowflake";

let server;
let workerLease = null;
let shuttingDown = false;


// ========================================
// APPLICATION STARTUP
// ========================================

async function startServer() {

    try {

        // Connect to primary and optional replica.
        await connectDB();

        // Connect to Redis.
        try {

            await connectRedis();

        } catch (error) {

            if (USE_SNOWFLAKE) {

                throw new Error(
                    "Redis required for worker allocation"
                );
            }

            console.error(
                "Starting without Redis:",
                error.message
            );
        }

        // Allocate Snowflake worker ID.
        if (USE_SNOWFLAKE) {

            workerLease = new WorkerIdService();

            const workerId = await workerLease.acquire();

            process.env.WORKER_ID = String(workerId);

            initializeSnowflake(
                workerId,
                workerLease
            );

            // Start periodic lease renewal.
            workerLease.startRenewal(error => {

                console.error(
                    "Worker ownership lost:",
                    error.message
                );

                shutdown("LEASE_LOST");
            });
        }

        // Start HTTP server.
        server = app.listen(PORT, () => {

            console.log("-------------------------");

            console.log(`Instance: ${INSTANCE_ID}`);

            console.log(`Port: ${PORT}`);

            console.log(
                `Worker ID: ${process.env.WORKER_ID ?? "N/A"}`
            );

            console.log(`Process ID: ${process.pid}`);

            console.log("-------------------------");
        });

        server.on("error", error => {

            console.error(
                "Server error:",
                error.message
            );

            process.exit(1);
        });

    } catch (error) {

        console.error(
            "Application startup failed:",
            error.message
        );

        process.exit(1);
    }
}


// ========================================
// GRACEFUL SHUTDOWN
// ========================================

async function shutdown(signal) {

    if (shuttingDown) return;

    shuttingDown = true;

    console.log(`${INSTANCE_ID} received ${signal}`);

    // Stop generating IDs under this lease.
    if (workerLease) {

        workerLease.invalidate();
    }

    // Prevent indefinite shutdown.
    const timeout = setTimeout(() => {

        console.error("Forced shutdown");

        process.exit(1);

    }, 10000);

    timeout.unref();

    try {

        // Stop accepting new HTTP requests.
        if (server) {

            await new Promise((resolve, reject) => {

                server.close(error => {

                    if (error) reject(error);

                    else resolve();
                });
            });
        }

        // Close both primary and replica connection pools.
        await closeDB();

        // Leave the worker reservation to expire naturally.
        // Avoid immediate worker ID reuse.

        if (redisClient.isOpen) {

            await redisClient.close();
        }

        clearTimeout(timeout);

        console.log(
            `${INSTANCE_ID} stopped gracefully`
        );

        process.exit(
            signal === "LEASE_LOST" ? 1 : 0
        );

    } catch (error) {

        console.error(
            "Shutdown failed:",
            error.message
        );

        process.exit(1);
    }
}


// ========================================
// PROCESS SIGNAL HANDLERS
// ========================================

process.on("SIGTERM", () => shutdown("SIGTERM"));

process.on("SIGINT", () => shutdown("SIGINT"));

startServer();