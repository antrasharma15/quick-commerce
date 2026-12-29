
const { pool } = require("../config/db");

const {
    connectRedis,
    redisClient
} = require("../config/redis");

const {
    connectRabbitMQ,
    getChannel
} = require("../config/rabbitmq");

// ==========================================
// CONFIGURATION
// ==========================================

const QUEUE_NAME = "dispatch_queue";
const SEARCH_RADIUS_KM = 3;
const RESERVATION_TTL_SECONDS = 300;

const RETRY_EXCHANGE = "dispatch_retry_exchange";
const RETRY_ROUTING_KEY = "dispatch.retry";

const DLX_EXCHANGE = "dispatch_dlx";
const DLQ_ROUTING_KEY = "dispatch.failed";

const MAX_RETRIES = 3;

// Permanent errors should go directly to the DLQ.
class PermanentDispatchError extends Error {
    constructor(message) {
        super(message);
        this.name = "PermanentDispatchError";
    }
}

// ==========================================
// FIND NEARBY DRIVERS USING REDIS GEO
// ==========================================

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

// ==========================================
// RELEASE DRIVER RESERVATION SAFELY
// ==========================================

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

// ==========================================
// RESERVE ONE AVAILABLE DRIVER
// ==========================================

async function reserveDriver(driver, orderId) {
    const driverId = driver.member;

    const statusKey = `driver:status:${driverId}`;
    const assignmentKey = `driver:assignment:${driverId}`;

    const status = await redisClient.get(statusKey);

    if (status !== "AVAILABLE") {
        return false;
    }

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
        await redisClient.set(statusKey, "BUSY");
        return true;

    } catch (error) {
        await releaseDriverReservation(driverId, orderId);
        throw error;
    }
}

// ==========================================
// SAVE DRIVER ASSIGNMENT IN POSTGRESQL
// ==========================================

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
// Restore driver statuses from PostgreSQL after Redis restart


async function restoreDriverStatuses() {
    console.log("Starting driver status recovery...");

    // Get all registered drivers from Redis GEO.
    const drivers = await redisClient.zRange(
        "qc:drivers",
        0,
        -1
    );

    // Find drivers with active assignments in PostgreSQL.
    const result = await pool.query(
        `SELECT DISTINCT assigned_driver_id
         FROM orders
         WHERE dispatch_status = 'ASSIGNED'
         AND assigned_driver_id IS NOT NULL`
    );

    const busyDrivers = new Set(
        result.rows.map(row => row.assigned_driver_id)
    );

    // Restore every registered driver's status.
    for (const driverId of drivers) {
        const status = busyDrivers.has(driverId)
            ? "BUSY"
            : "AVAILABLE";

        await redisClient.set(
            `driver:status:${driverId}`,
            status
        );

        console.log(
            `Restored status: ${driverId} -> ${status}`
        );
    }

    console.log("Driver status recovery completed.");
}

// ==========================================
// PROCESS ONE CONFIRMED ORDER
// ==========================================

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
        throw new PermanentDispatchError(
            "Invalid dispatch order data"
        );
    }

    // Check whether the order exists and is already assigned.
    const existingOrder = await pool.query(
        `SELECT assigned_driver_id
         FROM orders
         WHERE order_id = $1`,
        [order.orderId]
    );

    if (existingOrder.rowCount === 0) {
        throw new PermanentDispatchError(
            "Confirmed order not found in PostgreSQL"
        );
    }

    if (existingOrder.rows[0].assigned_driver_id) {
        console.log(`Order already assigned: ${order.orderId}`);
        return;
    }

    // Find nearby drivers.
    const nearbyDrivers = await findNearbyDrivers(
        order.deliveryLat,
        order.deliveryLng
    );

    console.log(
        `Found ${nearbyDrivers.length} nearby drivers for ${order.orderId}`
    );

    // Try drivers from nearest to farthest.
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

    throw new Error("No available driver could be reserved");
}

// ==========================================
// PUBLISH FAILED MESSAGE TO RETRY OR DLQ
// ==========================================

async function publishFailureMessage(
    channel,
    order,
    retryCount,
    error,
    destination
) {
    const isRetry = destination === "retry";

    const exchange = isRetry
        ? RETRY_EXCHANGE
        : DLX_EXCHANGE;

    const routingKey = isRetry
        ? RETRY_ROUTING_KEY
        : DLQ_ROUTING_KEY;

    const message = Buffer.from(JSON.stringify(order));

    channel.publish(
        exchange,
        routingKey,
        message,
        {
            persistent: true,
            headers: {
                "x-dispatch-retry-count": retryCount,
                "x-dispatch-error": error.message
            }
        }
    );

    // Wait until RabbitMQ confirms the published message.
    await channel.waitForConfirms();
}

// ==========================================
// START DISPATCH WORKER
// ==========================================

async function startDispatchWorker() {
    try {
        await connectRedis();
        await connectRabbitMQ();

        await restoreDriverStatuses();
        const channel = getChannel();

        await channel.prefetch(1);

        console.log("Dispatch Worker started...");
        console.log(`Waiting for messages in ${QUEUE_NAME}`);
        console.log(`Maximum dispatch retries: ${MAX_RETRIES}`);

        await channel.consume(
            QUEUE_NAME,
            async (message) => {
                if (message === null) return;

                let order;
                let retryCount = 0;

                try {
                    const headers = message.properties.headers || {};

                    retryCount = Number(
                        headers["x-dispatch-retry-count"] || 0
                    );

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

                    // Invalid JSON is a permanent message error.
                    const isPermanent =
                        error instanceof PermanentDispatchError ||
                        error instanceof SyntaxError;

                    const shouldRetry =
                        !isPermanent &&
                        retryCount < MAX_RETRIES;

                    try {
                        if (shouldRetry) {
                            const nextRetry = retryCount + 1;

                            console.log(
                                `Scheduling dispatch retry ${nextRetry}/${MAX_RETRIES}`
                            );

                            await publishFailureMessage(
                                channel,
                                order,
                                nextRetry,
                                error,
                                "retry"
                            );

                            console.log(
                                "Dispatch retry message published"
                            );

                        } else {
                            console.log(
                                isPermanent
                                    ? "Permanent error. Sending to Dispatch DLQ."
                                    : "Maximum retries reached. Sending to Dispatch DLQ."
                            );

                            await publishFailureMessage(
                                channel,
                                order || {
                                    invalidMessage:
                                        message.content.toString()
                                },
                                retryCount,
                                error,
                                "dlq"
                            );

                            console.log(
                                "Message published to Dispatch DLQ"
                            );
                        }

                        // Acknowledge original only after publication succeeds.
                        channel.ack(message);

                    } catch (publishError) {
                        console.error(
                            "Could not publish failure message:",
                            publishError.message
                        );

                        // Leave the original unacknowledged.
                        // RabbitMQ can redeliver it if the channel closes.
                    }
                }
            },
            { noAck: false }
        );

    } catch (error) {
        console.error(
            "Dispatch worker startup failed:",
            error
        );

        process.exit(1);
    }
}

startDispatchWorker();
