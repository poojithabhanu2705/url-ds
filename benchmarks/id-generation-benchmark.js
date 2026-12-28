const crypto = require("crypto");
const { performance } = require("perf_hooks");

const {
    SnowflakeGenerator
} = require("../src/utils/snowflake");

const {
    encodeBase62
} = require("../src/utils/base62");

const TOTAL_IDS = 100000;
const WARMUP = 10000;
const RUNS = 5;

const generator = new SnowflakeGenerator(0);

function randomCode() {
    return crypto
        .randomBytes(8)
        .toString("base64url")
        .slice(0, 7);
}

async function snowflakeCode() {
    const id = await generator.generate();
    return "sf_" + encodeBase62(id);
}

async function benchmark(name, generate) {
    for (let i = 0; i < WARMUP; i++) {
        await generate();
    }

    const codes = new Set();

    let duplicates = 0;
    let totalLength = 0;
    let minLength = Infinity;
    let maxLength = 0;

    const start = performance.now();

    for (let i = 0; i < TOTAL_IDS; i++) {
        const code = await generate();

        if (codes.has(code)) {
            duplicates++;
        }

        codes.add(code);

        totalLength += code.length;
        minLength = Math.min(minLength, code.length);
        maxLength = Math.max(maxLength, code.length);
    }

    const duration = performance.now() - start;

    const throughput = TOTAL_IDS / (duration / 1000);

    console.log(`\n--- ${name} ---`);
    console.log("Generated:", TOTAL_IDS);
    console.log("Unique:", codes.size);
    console.log("Duplicates:", duplicates);
    console.log("Duration:", duration.toFixed(2), "ms");

    console.log(
        "Throughput:",
        throughput.toFixed(2),
        "IDs/sec"
    );

    console.log(
        "Average time:",
        (duration * 1000 / TOTAL_IDS).toFixed(3),
        "microseconds/ID"
    );

    console.log(
        "Average code length:",
        (totalLength / TOTAL_IDS).toFixed(2)
    );

    console.log("Minimum length:", minLength);
    console.log("Maximum length:", maxLength);

    return throughput;
}

function median(values) {
    const sorted = [...values].sort((a, b) => a - b);
    return sorted[Math.floor(sorted.length / 2)];
}

async function main() {
    const randomResults = [];
    const snowflakeResults = [];

    for (let run = 1; run <= RUNS; run++) {
        console.log(`\n========== RUN ${run} ==========`);

        if (run % 2 === 1) {
            randomResults.push(
                await benchmark("Random", randomCode)
            );

            snowflakeResults.push(
                await benchmark("Snowflake", snowflakeCode)
            );
        } else {
            snowflakeResults.push(
                await benchmark("Snowflake", snowflakeCode)
            );

            randomResults.push(
                await benchmark("Random", randomCode)
            );
        }
    }

    const randomMedian = median(randomResults);
    const snowflakeMedian = median(snowflakeResults);

    console.log("\n========== FINAL SUMMARY ==========");

    console.log(
        "Random median:",
        randomMedian.toFixed(2),
        "IDs/sec"
    );

    console.log(
        "Snowflake median:",
        snowflakeMedian.toFixed(2),
        "IDs/sec"
    );

    console.log(
        "Snowflake / Random:",
        (snowflakeMedian / randomMedian).toFixed(2) + "x"
    );

    console.log(
        "Throughput change:",
        (
            (snowflakeMedian - randomMedian) /
            randomMedian * 100
        ).toFixed(2) + "%"
    );
}

main().catch(error => {
    console.error(error);
    process.exitCode = 1;
});
