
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

        // Main order exchange
        await channel.assertExchange("orders_exchange", "topic", {
            durable: true
        });

        // Dead Letter Exchange
        await channel.assertExchange("orders_dlx", "direct", {
            durable: true
        });

        // Final Dead Letter Queue
        await channel.assertQueue("order_dlq", {
            durable: true
        });

        await channel.bindQueue(
            "order_dlq",
            "orders_dlx",
            "order.failed"
        );

        // Main order queue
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

        // Retry exchange
        await channel.assertExchange(
            "orders_retry_exchange",
            "direct",
            { durable: true }
        );

        // Retry queue with 60-second TTL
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

        console.log("Connected to RabbitMQ successfully");
        console.log("Main order queue is ready");
        console.log("Dead Letter Queue is configured");
        console.log("Retry queue is configured with 60-second TTL");

    } catch (error) {
        console.error("RabbitMQ connection error:", error);
        throw error;
    }
}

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

module.exports = {
    connectRabbitMQ,
    publishOrder,
    getChannel: () => channel
};
