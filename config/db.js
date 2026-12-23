const { Pool } = require("pg");

const pool = new Pool({
    user: "qc_user",
    host: "localhost",
    database: "quick_commerce",
    password: "qc_dev_password",
    port: 5432
});

pool.on("error", (err) => {
    console.error("Unexpected PostgreSQL error:", err);
});

async function testDatabaseConnection() {
    const result = await pool.query("SELECT NOW()");
    console.log("Connected to PostgreSQL successfully");
    console.log("Database time:", result.rows[0].now);
}

module.exports = {
    pool,
    testDatabaseConnection
};