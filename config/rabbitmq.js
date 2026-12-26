
const amqp = require("amqplib");

let connection;
let channel;

// Connect to RabbitMQ and configure exchange and queue
async function connectRabbitMQ() {
    try {
        connection = await amqp.connect(
            "amqp://qc_user:qc_dev_password@localhost:5672"
        );

        channel = await connection.createChannel();

        // Create the order exchange
        await channel.assertExchange("orders_exchange", "topic", {
            durable: true
        });

        // Create the order queue
        await channel.assertQueue("order_queue", {
            durable: true
        });

        // Bind queue to exchange
        await channel.bindQueue(
            "order_queue",
            "orders_exchange",
            "order.created"
        );

        console.log("Connected to RabbitMQ successfully");
        console.log("Order exchange and queue are ready");

    } catch (error) {
        console.error("RabbitMQ connection error:", error);
        throw error;
    }
}

// Publish an order message to RabbitMQ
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

// Export functions
module.exports = {
    connectRabbitMQ,
    publishOrder,
    getChannel: () => channel
};
