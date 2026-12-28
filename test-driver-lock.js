
const redis = require("redis");

const client = redis.createClient({
    url: "redis://localhost:6379"
});

client.on("error", (error) => {
    console.error("Redis error:", error);
});

async function testAtomicReservation() {
    try {
        await client.connect();

        const key = "driver:assignment:race-test";

        // Make sure the test starts with an empty key
        await client.del(key);

        console.log("Starting two simultaneous reservations...\n");

        // Both orders try to reserve the same driver
        const results = await Promise.all([
            client.set(key, "ORDER_A", {
                NX: true,
                EX: 60
            }),

            client.set(key, "ORDER_B", {
                NX: true,
                EX: 60
            })
        ]);

        console.log("ORDER_A result:", results[0]);
        console.log("ORDER_B result:", results[1]);

        const successfulReservations = results.filter(
            (result) => result === "OK"
        ).length;

        console.log("\nSuccessful reservations:", successfulReservations);
        console.log("Final reservation owner:", await client.get(key));

        if (successfulReservations === 1) {
            console.log("\nSUCCESS: Only one order reserved the driver.");
        } else {
            console.log("\nTEST FAILED: Unexpected reservation result.");
        }

    } catch (error) {
        console.error("Test failed:", error);
    } finally {
        if (client.isOpen) {
            await client.quit();
        }
    }
}

testAtomicReservation();
