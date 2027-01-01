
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
    // Release only if this order still owns the reservation.
    const result = await pool.query(
        `UPDATE drivers
         SET status = 'AVAILABLE',
             reservation_order_id = NULL,
             reservation_expires_at = NULL,
             updated_at = CURRENT_TIMESTAMP
         WHERE driver_id = $1
         AND status = 'RESERVED'
         AND reservation_order_id = $2
         RETURNING driver_id`,
        [driverId, orderId]
    );

    // Reservation was not owned by this order.
    if (result.rowCount === 0) {
        return false;
    }

    // Remove the Redis reservation only if it still belongs
    // to the same order.
    const script = `
        if redis.call("GET", KEYS[1]) == ARGV[1] then
            redis.call("DEL", KEYS[1])
            redis.call("SET", KEYS[2], "AVAILABLE")
            return 1
        end
        return 0
    `;

    await redisClient.eval(script, {
        keys: [
            `driver:assignment:${driverId}`,
            `driver:status:${driverId}`
        ],
        arguments: [orderId]
    });

    console.log(
        `Reservation released: ${driverId} for ${orderId}`
    );

    return true;
}


// ==========================================
// RESERVE ONE AVAILABLE DRIVER
// ==========================================


async function reserveDriver(driver, orderId) {
    const driverId = driver.member;

    // PostgreSQL performs the atomic reservation.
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
                 AND reservation_expires_at <= CURRENT_TIMESTAMP
             )
         )
         RETURNING driver_id`,
        [driverId, orderId]
    );

    // Another order already owns this driver.
    if (result.rowCount === 0) {
        return false;
    }

    try {
        // Synchronize the temporary reservation in Redis.
        await redisClient.set(
            `driver:assignment:${driverId}`,
            orderId,
            { EX: RESERVATION_TTL_SECONDS }
        );

        await redisClient.set(
            `driver:status:${driverId}`,
            "RESERVED"
        );

        console.log(
            `Driver ${driverId} reserved for ${orderId}`
        );

        return true;

    } catch (error) {
        // Compensate if Redis synchronization fails.
        await pool.query(
            `UPDATE drivers
             SET status = 'AVAILABLE',
                 reservation_order_id = NULL,
                 reservation_expires_at = NULL,
                 updated_at = CURRENT_TIMESTAMP
             WHERE driver_id = $1
             AND status = 'RESERVED'
             AND reservation_order_id = $2`,
            [driverId, orderId]
        );

        throw error;
    }
}


// ==========================================
// SAVE DRIVER ASSIGNMENT IN POSTGRESQL
// ==========================================

async function saveDriverAssignment(orderId, driverId) {
    const client = await pool.connect();

    try {
        await client.query("BEGIN");

        // Confirm that this order still owns the reservation.
        const driverResult = await client.query(
            `UPDATE drivers
             SET status = 'BUSY',
                 reservation_order_id = NULL,
                 reservation_expires_at = NULL,
                 updated_at = CURRENT_TIMESTAMP
             WHERE driver_id = $1
             AND status = 'RESERVED'
             AND reservation_order_id = $2
             AND reservation_expires_at > CURRENT_TIMESTAMP
             RETURNING driver_id`,
            [driverId, orderId]
        );

        if (driverResult.rowCount === 0) {
            await client.query("ROLLBACK");
            return false;
        }

        // Save the permanent order assignment.
        const orderResult = await client.query(
            `UPDATE orders
             SET assigned_driver_id = $1,
                 dispatch_status = 'ASSIGNED'
             WHERE order_id = $2
             AND assigned_driver_id IS NULL
             RETURNING order_id`,
            [driverId, orderId]
        );

        if (orderResult.rowCount === 0) {
            await client.query("ROLLBACK");
            return false;
        }

        // Both PostgreSQL updates succeed together.
        await client.query("COMMIT");

        // Remove the temporary Redis reservation only
        // if it still belongs to this order.
        const script = `
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                redis.call("DEL", KEYS[1])
                return 1
            end
            return 0
        `;

        await redisClient.eval(script, {
            keys: [`driver:assignment:${driverId}`],
            arguments: [orderId]
        });

        // Synchronize the permanent driver status.
        await redisClient.set(
            `driver:status:${driverId}`,
            "BUSY"
        );

        return true;

    } catch (error) {
        await client.query("ROLLBACK");
        throw error;

    } finally {
        client.release();
    }
}

async function cleanupExpiredReservations() {
    console.log("Checking for expired driver reservations...");

    const result = await pool.query(
        `WITH expired AS (
            SELECT driver_id, reservation_order_id
            FROM drivers
            WHERE status = 'RESERVED'
            AND reservation_expires_at <= CURRENT_TIMESTAMP
            FOR UPDATE SKIP LOCKED
        ),
        released AS (
            UPDATE drivers AS d
            SET status = 'AVAILABLE',
                reservation_order_id = NULL,
                reservation_expires_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            FROM expired AS e
            WHERE d.driver_id = e.driver_id
            AND d.status = 'RESERVED'
            AND d.reservation_order_id = e.reservation_order_id
            RETURNING d.driver_id, e.reservation_order_id
        )
        SELECT driver_id, reservation_order_id
        FROM released`
    );

    for (const row of result.rows) {
        const driverId = row.driver_id;
        const orderId = row.reservation_order_id;

        // Delete only the Redis reservation owned by this order.
        const script = `
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                redis.call("DEL", KEYS[1])
                redis.call("SET", KEYS[2], "AVAILABLE")
                return 1
            end
            return 0
        `;

        await redisClient.eval(script, {
            keys: [
                `driver:assignment:${driverId}`,
                `driver:status:${driverId}`
            ],
            arguments: [orderId]
        });

        console.log(
            `Expired reservation processed: ${driverId}`
        );
    }

    console.log(
        `Expired reservations cleaned: ${result.rowCount}`
    );
}

function startReservationCleanup() {
    console.log("Automatic reservation cleanup started.");

    setInterval(async () => {
        try {
            await cleanupExpiredReservations();

        } catch (error) {
            console.error(
                "Reservation cleanup failed:",
                error.message
            );
        }
    }, 30000); // Check every 30 seconds
}

// Restore driver statuses from PostgreSQL after Redis restart

async function restoreDriverStatuses() {
    console.log("Starting driver status recovery...");

    // Read permanent driver statuses from PostgreSQL.
    const result = await pool.query(
        `SELECT driver_id, status
         FROM drivers`
    );

    // Restore each driver's status in Redis.
    for (const row of result.rows) {
        await redisClient.set(
            `driver:status:${row.driver_id}`,
            row.status
        );

        console.log(
            `Restored status: ${row.driver_id} -> ${row.status}`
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

        // Release reservations that expired while the worker was offline.
        await cleanupExpiredReservations();

        // Restore permanent driver statuses from PostgreSQL.
        await restoreDriverStatuses();

        startReservationCleanup();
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
