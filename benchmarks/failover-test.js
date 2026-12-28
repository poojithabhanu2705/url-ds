const BASE_URL = "http://localhost:8080";

const sleep = (ms) =>
    new Promise(resolve => setTimeout(resolve, ms));

async function main() {
    const counts = {};
    let successful = 0;
    let failed = 0;
    let total = 0;

    const duration = 30000;
    const start = Date.now();

    console.log("Starting 30-second failover test...");
    console.log("Stop backend-2 after 5 seconds.\n");

    while (Date.now() - start < duration) {
        total++;

        try {
            const response = await fetch(
                `${BASE_URL}/health`,
                {
                    signal: AbortSignal.timeout(5000)
                }
            );

            if (!response.ok) {
                throw new Error(`HTTP ${response.status}`);
            }

            const data = await response.json();
            const instance = data.instanceId;

            counts[instance] =
                (counts[instance] || 0) + 1;

            successful++;

            console.log(
                `[${((Date.now() - start) / 1000).toFixed(2)}s]`,
                instance,
                "OK"
            );

        } catch (error) {
            failed++;

            console.log(
                `[${((Date.now() - start) / 1000).toFixed(2)}s]`,
                "FAILED:",
                error.message
            );
        }

        await sleep(100);
    }

    console.log("\n--- Failover Results ---");
    console.log("Total requests:", total);
    console.log("Successful:", successful);
    console.log("Failed:", failed);
    console.log(
        "Success rate:",
        `${(successful / total * 100).toFixed(2)}%`
    );

    console.table(counts);
}

main().catch(console.error);
