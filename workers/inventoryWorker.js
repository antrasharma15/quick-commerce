
const { pool } = require("../config/db");

const {
    connectRabbitMQ,
    getChannel,
    publishConfirmedOrder
} = require("../config/rabbitmq");

const QUEUE_NAME = "order_queue";
const RETRY_EXCHANGE = "orders_retry_exchange";
const RETRY_ROUTING_KEY = "order.retry";

const MAX_RETRIES = 3;

// Create permanent business errors
function permanentError(message) {
    const error = new Error(message);
    error.type = "PERMANENT";
    return error;
}

// Identify temporary infrastructure errors
function isTemporaryError(error) {
    if (error.type === "PERMANENT") {
        return false;
    }

    const temporaryCodes = [
        "ECONNREFUSED",
        "ECONNRESET",
        "ETIMEDOUT",
        "EHOSTUNREACH",
        "ENETUNREACH",
        "57P01",
        "57P02",
        "57P03",
        "53300",
        "40001",
        "40P01"
    ];

    return temporaryCodes.includes(error.code);
}

// Process an order using a PostgreSQL transaction
async function processOrder(order) {
    if (
        !order.orderId ||
        !order.userId ||
        !order.storeId ||
        !order.product ||
        !Number.isInteger(order.quantity) ||
        order.quantity <= 0 ||
        !Number.isFinite(order.deliveryLat) ||
        !Number.isFinite(order.deliveryLng) ||
        order.deliveryLat < -90 ||
        order.deliveryLat > 90 ||
        order.deliveryLng < -180 ||
        order.deliveryLng > 180
    ) {
        throw permanentError("Invalid order data");
    }

    const client = await pool.connect();
    let transactionStarted = false;

    try {
        await client.query("BEGIN");
        transactionStarted = true;

        const existingOrder = await client.query(
            "SELECT order_id FROM orders WHERE order_id = $1",
            [order.orderId]
        );

        if (existingOrder.rowCount > 0) {
            console.log(`Duplicate order ignored: ${order.orderId}`);

            await client.query("ROLLBACK");
            transactionStarted = false;

            return false;
        }

        const stockResult = await client.query(
            `UPDATE products
             SET stock = stock - $1
             WHERE store_id = $2
             AND name = $3
             AND stock >= $1
             RETURNING id`,
            [order.quantity, order.storeId, order.product]
        );

        if (stockResult.rowCount === 0) {
            throw permanentError(
                "Product not found or insufficient stock"
            );
        }

        const productId = stockResult.rows[0].id;

        await client.query(
            `INSERT INTO orders
     (
        order_id,
        user_id,
        store_id,
        product_id,
        quantity,
        status,
        delivery_lat,
        delivery_lng
     )
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
            [
                order.orderId,
                order.userId,
                order.storeId,
                productId,
                order.quantity,
                "CONFIRMED",
                order.deliveryLat,
                order.deliveryLng
            ]
        );

        await client.query("COMMIT");
        transactionStarted = false;

        console.log(`Order confirmed: ${order.orderId}`);

        // A new order was successfully committed
        return true;

    } catch (error) {
        if (transactionStarted) {
            try {
                await client.query("ROLLBACK");
            } catch (rollbackError) {
                console.error(
                    "Rollback failed:",
                    rollbackError.message
                );
            }
        }

        throw error;

    } finally {
        client.release();
    }
}

// Publish failed order to retry queue
async function sendToRetryQueue(channel, message, retryCount) {
    const order = JSON.parse(message.content.toString());
    const retryMessage = Buffer.from(JSON.stringify(order));

    channel.publish(
        RETRY_EXCHANGE,
        RETRY_ROUTING_KEY,
        retryMessage,
        {
            persistent: true,
            headers: {
                "x-retry-count": retryCount
            }
        }
    );

    await channel.waitForConfirms();

    console.log(
        `Order ${order.orderId} sent for retry ${retryCount}/${MAX_RETRIES}`
    );
}

// Start inventory worker
async function startInventoryWorker() {
    try {
        await connectRabbitMQ();

        const channel = getChannel();

        await channel.prefetch(1);

        console.log("Inventory Worker started...");
        console.log(`Waiting for messages in ${QUEUE_NAME}`);

        await channel.consume(
            QUEUE_NAME,
            async (message) => {
                if (message === null) return;

                try {
                    const order = JSON.parse(
                        message.content.toString()
                    );

                    console.log("Received order:", order.orderId);

                    const isNewOrder = await processOrder(order);

                    // Publish only newly confirmed orders
                    if (isNewOrder) {
                        await publishConfirmedOrder(order);
                    }

                    // Acknowledge after processing and publishing
                    channel.ack(message);

                    console.log(
                        `Message acknowledged: ${order.orderId}`
                    );

                } catch (error) {
                    console.error(
                        "Order processing failed:",
                        error.message
                    );

                    const headers = message.properties.headers || {};

                    const retryCount = Number(
                        headers["x-retry-count"] || 0
                    );

                    try {
                        if (error.type === "PERMANENT") {
                            console.log(
                                "Permanent failure. Sending to DLQ."
                            );

                            channel.nack(message, false, false);
                            return;
                        }

                        if (
                            isTemporaryError(error) &&
                            retryCount < MAX_RETRIES
                        ) {
                            await sendToRetryQueue(
                                channel,
                                message,
                                retryCount + 1
                            );

                            channel.ack(message);
                            return;
                        }

                        console.log(
                            "Retry limit reached or non-retryable error. Sending to DLQ."
                        );

                        channel.nack(message, false, false);

                    } catch (handlingError) {
                        console.error(
                            "Failure handling error:",
                            handlingError.message
                        );

                        channel.nack(message, false, true);
                    }
                }
            },
            { noAck: false }
        );

    } catch (error) {
        console.error("Worker startup failed:", error);
        process.exit(1);
    }
}

startInventoryWorker();
