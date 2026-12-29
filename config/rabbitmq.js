const amqp = require("amqplib");

let connection;
let channel;

async function connectRabbitMQ() {
    try {
        connection = await amqp.connect(
            "amqp://qc_user:qc_dev_password@localhost:5672"
        );

        // Create a publisher confirm channel
        channel = await connection.createConfirmChannel();

        // ==========================================
        // 1. MAIN ORDER EXCHANGE
        // ==========================================

        await channel.assertExchange("orders_exchange", "topic", {
            durable: true
        });

        // ==========================================
        // 2. ORDER DEAD LETTER EXCHANGE AND QUEUE
        // ==========================================

        await channel.assertExchange("orders_dlx", "direct", {
            durable: true
        });

        await channel.assertQueue("order_dlq", {
            durable: true
        });

        await channel.bindQueue(
            "order_dlq",
            "orders_dlx",
            "order.failed"
        );

        // ==========================================
        // 3. MAIN ORDER QUEUE
        // ==========================================

        await channel.assertQueue("order_queue", {
            durable: true,
            arguments: {
                "x-dead-letter-exchange": "orders_dlx",
                "x-dead-letter-routing-key": "order.failed"
            }
        });

        await channel.bindQueue(
            "order_queue",
            "orders_exchange",
            "order.created"
        );

        // ==========================================
        // 4. ORDER RETRY EXCHANGE AND QUEUE
        // ==========================================

        await channel.assertExchange(
            "orders_retry_exchange",
            "direct",
            { durable: true }
        );

        await channel.assertQueue("order_retry_queue", {
            durable: true,
            arguments: {
                "x-message-ttl": 60000,
                "x-dead-letter-exchange": "orders_exchange",
                "x-dead-letter-routing-key": "order.created"
            }
        });

        await channel.bindQueue(
            "order_retry_queue",
            "orders_retry_exchange",
            "order.retry"
        );

        // ==========================================
        // 5. DISPATCH EXCHANGE AND MAIN QUEUE
        // ==========================================

        await channel.assertExchange(
            "dispatch_exchange",
            "direct",
            { durable: true }
        );

        await channel.assertQueue("dispatch_queue", {
            durable: true
        });

        await channel.bindQueue(
            "dispatch_queue",
            "dispatch_exchange",
            "order.confirmed"
        );

        // ==========================================
        // 6. DISPATCH RETRY EXCHANGE AND QUEUE
        // ==========================================

        await channel.assertExchange(
            "dispatch_retry_exchange",
            "direct",
            { durable: true }
        );

        await channel.assertQueue("dispatch_retry_queue", {
            durable: true,
            arguments: {
                "x-message-ttl": 60000,
                "x-dead-letter-exchange": "dispatch_exchange",
                "x-dead-letter-routing-key": "order.confirmed"
            }
        });

        await channel.bindQueue(
            "dispatch_retry_queue",
            "dispatch_retry_exchange",
            "dispatch.retry"
        );

        // ==========================================
        // 7. DISPATCH DEAD LETTER EXCHANGE AND QUEUE
        // ==========================================

        await channel.assertExchange(
            "dispatch_dlx",
            "direct",
            { durable: true }
        );

        await channel.assertQueue("dispatch_dlq", {
            durable: true
        });

        await channel.bindQueue(
            "dispatch_dlq",
            "dispatch_dlx",
            "dispatch.failed"
        );

        // ==========================================
        // 8. CONNECTION STATUS
        // ==========================================

        console.log("Connected to RabbitMQ successfully");

        console.log("Main order exchange and queue are ready");
        console.log("Order Dead Letter Queue is configured");
        console.log("Order retry queue configured with 60-second TTL");

        console.log("Dispatch exchange and queue are ready");
        console.log("Dispatch retry queue configured with 60-second TTL");
        console.log("Dispatch Dead Letter Queue is configured");

    } catch (error) {
        console.error("RabbitMQ connection error:", error);
        throw error;
    }
}

// ==========================================
// PUBLISH A NEW ORDER
// ==========================================

function publishOrder(order) {
    if (!channel) {
        throw new Error("RabbitMQ channel is not initialized");
    }

    const message = Buffer.from(JSON.stringify(order));

    channel.publish(
        "orders_exchange",
        "order.created",
        message,
        { persistent: true }
    );

    console.log("Order published to RabbitMQ:", order.orderId);
}

// ==========================================
// PUBLISH A CONFIRMED ORDER FOR DISPATCH
// ==========================================

async function publishConfirmedOrder(order) {
    if (!channel) {
        throw new Error("RabbitMQ channel is not initialized");
    }

    const message = Buffer.from(JSON.stringify(order));

    channel.publish(
        "dispatch_exchange",
        "order.confirmed",
        message,
        { persistent: true }
    );

    await channel.waitForConfirms();

    console.log(
        "Confirmed order published for dispatch:",
        order.orderId
    );
}

// ==========================================
// EXPORT FUNCTIONS
// ==========================================

module.exports = {
    connectRabbitMQ,
    publishOrder,
    publishConfirmedOrder,
    getChannel: () => channel
};