const express = require("express");
const app = express();

const urlRoutes = require("./routes/urlRoutes");
const redirectRoutes = require("./routes/redirectRoutes");

const INSTANCE_ID =
    process.env.INSTANCE_ID ||
    `instance-${process.env.PORT || 3000}`;

app.use((req, res, next) => {
    res.setHeader("X-Instance-Id", INSTANCE_ID);
    next();
});

app.use(express.json());

app.get("/health", (req, res) => {
    res.status(200).json({
        status: "OK",
        message: "URL Shortener is running",
        instanceId: INSTANCE_ID,
        workerId: process.env.WORKER_ID ?? null,
        pid: process.pid,
        port: Number(process.env.PORT || 3000)
    });
});

app.use("/urls", urlRoutes);
app.use("/r", redirectRoutes);

module.exports = app;