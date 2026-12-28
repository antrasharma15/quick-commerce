
const { pool } = require("../config/db");

const {
    connectRedis,
    redisClient
} = require("../config/redis");

const {
    connectRabbitMQ,
    getChannel
} = require("../config/rabbitmq");

const QUEUE_NAME = "dispatch_queue";
const SEARCH_RADIUS_KM = 3;
const RESERVATION_TTL_SECONDS = 300;

// Find nearby drivers using Redis GEO
async function findNearbyDrivers(lat, lng) {
    return await redisClient.geoSearchWith(
        "qc:drivers",
        {
            longitude: lng,
            latitude: lat
        },
        {
            radius: SEARCH_RADIUS_KM,
            unit: "km"
        },
        ["WITHDIST"],
        "ASC"
    );
}

// Release a reservation only if it belongs to this order.
// This prevents one order from deleting another order's reservation.
async function releaseDriverReservation(driverId, orderId) {
    const assignmentKey = `driver:assignment:${driverId}`;
    const statusKey = `driver:status:${driverId}`;

    const script = `
        if redis.call("GET", KEYS[1]) == ARGV[1] then
            redis.call("DEL", KEYS[1])
            redis.call("SET", KEYS[2], "AVAILABLE")
            return 1
        end
        return 0
    `;

    return await redisClient.eval(script, {
        keys: [assignmentKey, statusKey],
        arguments: [orderId]
    });
}

// Reserve one available driver
async function reserveDriver(driver, orderId) {
    const driverId = driver.member;

    const statusKey = `driver:status:${driverId}`;
    const assignmentKey = `driver:assignment:${driverId}`;

    const status = await redisClient.get(statusKey);

    if (status !== "AVAILABLE") {
        return false;
    }

    // Atomic reservation attempt
    const reservation = await redisClient.set(
        assignmentKey,
        orderId,
        {
            NX: true,
            EX: RESERVATION_TTL_SECONDS
        }
    );

    if (reservation !== "OK") {
        return false;
    }

    try {
        // Mark the reserved driver as busy
        await redisClient.set(statusKey, "BUSY");

        return true;

    } catch (error) {
        await releaseDriverReservation(driverId, orderId);
        throw error;
    }
}

// Assign an order to a driver in PostgreSQL
async function saveDriverAssignment(orderId, driverId) {
    const result = await pool.query(
        `UPDATE orders
         SET assigned_driver_id = $1,
             dispatch_status = 'ASSIGNED'
         WHERE order_id = $2
         AND assigned_driver_id IS NULL
         RETURNING order_id`,
        [driverId, orderId]
    );

    return result.rowCount > 0;
}

// Process one confirmed order
async function processDispatch(order) {
    if (
        !order.orderId ||
        !Number.isFinite(order.deliveryLat) ||
        !Number.isFinite(order.deliveryLng) ||
        order.deliveryLat < -90 ||
        order.deliveryLat > 90 ||
        order.deliveryLng < -180 ||
        order.deliveryLng > 180
    ) {
        throw new Error("Invalid dispatch order data");
    }

    // Check whether this order already has a driver
    const existingOrder = await pool.query(
        `SELECT assigned_driver_id
         FROM orders
         WHERE order_id = $1`,
        [order.orderId]
    );

    if (existingOrder.rowCount === 0) {
        throw new Error("Confirmed order not found in PostgreSQL");
    }

    if (existingOrder.rows[0].assigned_driver_id) {
        console.log(
            `Order already assigned: ${order.orderId}`
        );
        return;
    }

    // Find nearby drivers
    const nearbyDrivers = await findNearbyDrivers(
        order.deliveryLat,
        order.deliveryLng
    );

    console.log(
        `Found ${nearbyDrivers.length} nearby drivers for ${order.orderId}`
    );

    // Try drivers from nearest to farthest
    for (const driver of nearbyDrivers) {
        const driverId = driver.member;

        const reserved = await reserveDriver(
            driver,
            order.orderId
        );

        if (!reserved) {
            continue;
        }

        console.log(
            `Driver reserved: ${driverId} for ${order.orderId}`
        );

        try {
            const assigned = await saveDriverAssignment(
                order.orderId,
                driverId
            );

            if (!assigned) {
                throw new Error(
                    "Order assignment was not saved"
                );
            }

            console.log(
                `Order ${order.orderId} assigned to ${driverId}`
            );

            console.log(
                `Driver distance: ${Number(driver.distance)} km`
            );

            return;

        } catch (error) {
            await releaseDriverReservation(
                driverId,
                order.orderId
            );

            throw error;
        }
    }

    // No driver could be reserved
    throw new Error("No available driver could be reserved");
}

// Start dispatch worker
async function startDispatchWorker() {
    try {
        await connectRedis();
        await connectRabbitMQ();

        const channel = getChannel();

        await channel.prefetch(1);

        console.log("Dispatch Worker started...");
        console.log(`Waiting for messages in ${QUEUE_NAME}`);

        await channel.consume(
            QUEUE_NAME,
            async (message) => {
                if (message === null) return;

                let order;

                try {
                    order = JSON.parse(
                        message.content.toString()
                    );

                    console.log(
                        "Received confirmed order:",
                        order.orderId
                    );

                    await processDispatch(order);

                    channel.ack(message);

                    console.log(
                        `Dispatch message acknowledged: ${order.orderId}`
                    );

                } catch (error) {
                    console.error(
                        "Dispatch processing failed:",
                        error.message
                    );

                    // Requeue for now. A dedicated delayed retry
                    // and dead-letter topology will be added next.
                    channel.nack(message, false, true);
                }
            },
            { noAck: false }
        );

    } catch (error) {
        console.error("Dispatch worker startup failed:", error);
        process.exit(1);
    }
}

startDispatchWorker();
