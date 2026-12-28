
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


        // Dispatch exchange
        await channel.assertExchange(
            "dispatch_exchange",
            "direct",
            { durable: true }
        );

        // Dispatch queue
        await channel.assertQueue("dispatch_queue", {
            durable: true
        });

        // Bind dispatch queue to confirmed orders
        await channel.bindQueue(
            "dispatch_queue",
            "dispatch_exchange",
            "order.confirmed"
        );

        console.log("Dispatch exchange is ready");
        console.log("Dispatch queue is ready");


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



module.exports = {
    connectRabbitMQ,
    publishOrder,
    publishConfirmedOrder,
    getChannel: () => channel
};
