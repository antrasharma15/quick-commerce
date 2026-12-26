
const { pool } = require("../config/db");

const {
    connectRabbitMQ,
    getChannel
} = require("../config/rabbitmq");

const QUEUE_NAME = "order_queue";

// Process one order safely using a PostgreSQL transaction
async function processOrder(order) {

    // Validate incoming order data
    if (
        !order.orderId ||
        !order.userId ||
        !order.storeId ||
        !order.product ||
        !Number.isInteger(order.quantity) ||
        order.quantity <= 0
    ) {
        throw new Error("Invalid order data");
    }

    const client = await pool.connect();

    try {
        // Start database transaction
        await client.query("BEGIN");

        // Check whether this order already exists
        const existingOrder = await client.query(
            "SELECT order_id FROM orders WHERE order_id = $1",
            [order.orderId]
        );

        if (existingOrder.rowCount > 0) {
            console.log(`Duplicate order ignored: ${order.orderId}`);

            await client.query("ROLLBACK");
            return;
        }

        // Atomically reserve product stock
        const stockResult = await client.query(
            `UPDATE products
             SET stock = stock - $1
             WHERE store_id = $2
             AND name = $3
             AND stock >= $1
             RETURNING id`,
            [
                order.quantity,
                order.storeId,
                order.product
            ]
        );

        // Check whether stock reservation succeeded
        if (stockResult.rowCount === 0) {
            throw new Error(
                "Product not found or insufficient stock"
            );
        }

        const productId = stockResult.rows[0].id;

        // Insert the confirmed order
        await client.query(
            `INSERT INTO orders
             (order_id, user_id, store_id, product_id, quantity, status)
             VALUES ($1, $2, $3, $4, $5, $6)`,
            [
                order.orderId,
                order.userId,
                order.storeId,
                productId,
                order.quantity,
                "CONFIRMED"
            ]
        );

        // Save both stock update and order together
        await client.query("COMMIT");

        console.log(`Order confirmed: ${order.orderId}`);

    } catch (error) {

        // Undo database changes if anything fails
        await client.query("ROLLBACK");

        throw error;

    } finally {
        // Release database connection
        client.release();
    }
}


// Start the inventory worker
async function startInventoryWorker() {

    try {
        // Connect to RabbitMQ
        await connectRabbitMQ();

        const channel = getChannel();

        // Process one unacknowledged message at a time
        await channel.prefetch(1);

        console.log("Inventory Worker started...");
        console.log(`Waiting for messages in ${QUEUE_NAME}`);

        // Listen for incoming order messages
        await channel.consume(
            QUEUE_NAME,
            async (message) => {

                if (message === null) {
                    return;
                }

                try {
                    // Convert message into JavaScript object
                    const order = JSON.parse(
                        message.content.toString()
                    );

                    console.log("Received order:", order.orderId);

                    // Process the order
                    await processOrder(order);

                    // Acknowledge successful or duplicate order
                    channel.ack(message);

                    console.log(
                        `Message acknowledged: ${order.orderId}`
                    );

                } catch (error) {

                    console.error(
                        "Order processing failed:",
                        error.message
                    );

                    // Reject the failed message without requeuing
                    channel.nack(message, false, false);
                }
            },
            { noAck: false }
        );

    } catch (error) {
        console.error("Worker startup failed:", error);
        process.exit(1);
    }
}


// Start the worker
startInventoryWorker();
