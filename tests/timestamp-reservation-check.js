require("dotenv").config();

const assert = require("node:assert/strict");
const { pool } = require("../src/config/db");

const {
    reserveTimestampWindow
} = require(
    "../src/services/timestampReservationService"
);

async function main() {
    const workerId = 1023;
    const REQUESTS = 100;

    console.log("Testing concurrent timestamp reservations...");

    const windows = await Promise.all(
        Array.from(
            { length: REQUESTS },
            () => reserveTimestampWindow(workerId)
        )
    );

    windows.sort((a, b) => {
        if (a.start < b.start) return -1;
        if (a.start > b.start) return 1;
        return 0;
    });

    for (let i = 0; i < windows.length; i++) {
        const current = windows[i];

        assert.equal(
            current.end - current.start + 1n,
            10000n,
            "Incorrect reservation size"
        );

        if (i > 0) {
            const previous = windows[i - 1];

            assert.ok(
                current.start > previous.end,
                "Overlapping timestamp windows detected"
            );
        }
    }

    console.log({
        workerId,
        reservations: windows.length,
        timestampsPerWindow: 10000,
        overlappingWindows: 0,
        firstTimestamp: windows[0].start.toString(),
        lastTimestamp:
            windows[windows.length - 1].end.toString()
    });

    console.log("All reservation checks passed.");
}

main()
    .catch(error => {
        console.error(error);
        process.exitCode = 1;
    })
    .finally(async () => {
        await pool.end();
    });
