
const amqp = require("amqplib");

let connection;
let channel;

async function connectRabbitMQ() {
    try {
        connection = await amqp.connect(
            "amqp://qc_user:qc_dev_password@localhost:5672"
        );

        channel = await connection.createChannel();

        // Main order exchange
        await channel.assertExchange("orders_exchange", "topic", {
            durable: true
        });

        // Dead Letter Exchange
        await channel.assertExchange("orders_dlx", "direct", {
            durable: true
        });

        // Dead Letter Queue
        await channel.assertQueue("order_dlq", {
            durable: true
        });

        // Bind DLQ to Dead Letter Exchange
        await channel.bindQueue(
            "order_dlq",
            "orders_dlx",
            "order.failed"
        );

        // Main order queue with DLX configuration
        await channel.assertQueue("order_queue", {
            durable: true,
            arguments: {
                "x-dead-letter-exchange": "orders_dlx",
                "x-dead-letter-routing-key": "order.failed"
            }
        });

        // Bind main queue to main exchange
        await channel.bindQueue(
            "order_queue",
            "orders_exchange",
            "order.created"
        );

        console.log("Connected to RabbitMQ successfully");
        console.log("Main order queue is ready");
        console.log("Dead Letter Queue is configured");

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
