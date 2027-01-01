const { Pool } = require("pg");

const pool = new Pool({
    user: "qc_user",
    host: "localhost",
    database: "quick_commerce",
    password: "qc_dev_password",
    port: 5432
});

async function reserveDriver(driverId, orderId) {
    const result = await pool.query(
        `UPDATE drivers
         SET status = 'RESERVED',
             reservation_order_id = $2,
             reservation_expires_at =
                 CURRENT_TIMESTAMP + INTERVAL '5 minutes',
             updated_at = CURRENT_TIMESTAMP
         WHERE driver_id = $1
         AND status = 'AVAILABLE'
         RETURNING driver_id`,
        [driverId, orderId]
    );

    return result.rowCount === 1;
}

async function testConcurrency() {
    try {
        const driverId = "driver-concurrency-test";

        // Create an isolated test driver.
        await pool.query(
            `INSERT INTO drivers (
                driver_id,
                status,
                latitude,
                longitude
            )
            VALUES ($1, 'AVAILABLE', 12.9716, 77.5946)
            ON CONFLICT (driver_id) DO UPDATE
            SET status = 'AVAILABLE',
                reservation_order_id = NULL,
                reservation_expires_at = NULL`,
            [driverId]
        );

        console.log("Starting simultaneous reservations...\n");

        const results = await Promise.all([
            reserveDriver(driverId, "TEST_ORDER_A"),
            reserveDriver(driverId, "TEST_ORDER_B")
        ]);

        console.log("TEST_ORDER_A:", results[0]);
        console.log("TEST_ORDER_B:", results[1]);

        const successCount = results.filter(Boolean).length;

        console.log("\nSuccessful reservations:", successCount);

        const finalState = await pool.query(
            `SELECT driver_id, status, reservation_order_id
             FROM drivers
             WHERE driver_id = $1`,
            [driverId]
        );

        console.table(finalState.rows);

        if (successCount === 1) {
            console.log(
                "\nSUCCESS: Only one order reserved the driver."
            );
        } else {
            console.log(
                "\nTEST FAILED: Expected exactly one reservation."
            );
        }

    } catch (error) {
        console.error("Concurrency test failed:", error);
    } finally {
        await pool.end();
    }
}

testConcurrency();
