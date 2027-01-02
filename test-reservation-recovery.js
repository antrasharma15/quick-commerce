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
         AND (
             status = 'AVAILABLE'
             OR (
                 status = 'RESERVED'
                 AND reservation_order_id = $2
             )
             OR (
                 status = 'RESERVED'
                 AND reservation_expires_at <= CURRENT_TIMESTAMP
             )
         )
         RETURNING driver_id, reservation_order_id`,
        [driverId, orderId]
    );

    return result.rows[0] || null;
}

async function testRecovery() {
    const driverId = "driver-recovery-test";
    const orderId = "ORDER_RECOVERY_TEST";

    try {
        // Create an isolated test driver.
        await pool.query(
            `INSERT INTO drivers (driver_id, status)
             VALUES ($1, 'AVAILABLE')
             ON CONFLICT (driver_id) DO UPDATE
             SET status = 'AVAILABLE',
                 reservation_order_id = NULL,
                 reservation_expires_at = NULL`,
            [driverId]
        );

        console.log("First reservation attempt...");

        const first = await reserveDriver(driverId, orderId);

        console.log("First reservation:", first);

        console.log("\nSimulating worker restart...");
        console.log("The original reservation remains in PostgreSQL.");

        console.log("\nRetrying the same order...");

        const second = await reserveDriver(driverId, orderId);

        console.log("Second reservation:", second);

        console.log("\nTrying a different order...");

        const third = await reserveDriver(
            driverId,
            "ORDER_DIFFERENT_TEST"
        );

        console.log("Different order reservation:", third);

        if (
            first &&
            second &&
            !third &&
            second.reservation_order_id === orderId
        ) {
            console.log(
                "\nSUCCESS: Same order reused its reservation."
            );
            console.log(
                "SUCCESS: Different order was rejected."
            );
        } else {
            console.log("\nTEST FAILED.");
        }

    } catch (error) {
        console.error("Recovery test failed:", error);

    } finally {
        // Clean up the isolated test driver.
        await pool.query(
            `UPDATE drivers
             SET status = 'AVAILABLE',
                 reservation_order_id = NULL,
                 reservation_expires_at = NULL
             WHERE driver_id = $1`,
            [driverId]
        );

        await pool.end();
    }
}

testRecovery();
