const ALPHABET =
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

const BASE = 62n;

function encodeBase62(id) {
    if (typeof id !== "bigint" || id < 0n) {
        throw new Error("Invalid ID");
    }

    if (id === 0n) {
        return "0";
    }

    let result = "";

    while (id > 0n) {
        const remainder = id % BASE;

        result = ALPHABET[Number(remainder)] + result;

        id = id / BASE;
    }

    return result;
}

function decodeBase62(code) {
    if (typeof code !== "string" || code.length === 0) {
        throw new Error("Invalid short code");
    }

    let result = 0n;

    for (const char of code) {
        const value = ALPHABET.indexOf(char);

        if (value === -1) {
            throw new Error("Invalid Base62 character");
        }

        result = result * BASE + BigInt(value);
    }

    return result;
}

module.exports = {
    encodeBase62,
    decodeBase62
};