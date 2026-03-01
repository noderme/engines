"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.connectRabbitMQ = connectRabbitMQ;
exports.closeRabbitMQ = closeRabbitMQ;
exports.getChannel = getChannel;
const amqplib_1 = __importDefault(require("amqplib"));
let connection = null;
let channel = null;
const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost";
async function connectRabbitMQ() {
    try {
        if (!connection) {
            connection = (await amqplib_1.default.connect(RABBITMQ_URL));
            console.log("✅ Connected to RabbitMQ");
            connection.on("error", (err) => {
                console.error("❌ RabbitMQ connection error:", err);
                connection = null;
            });
            connection.on("close", () => {
                console.log("⚠️  RabbitMQ connection closed");
                connection = null;
            });
        }
        if (!channel && connection) {
            channel = await connection.createChannel();
            console.log("✅ RabbitMQ channel created");
        }
        if (!connection || !channel) {
            throw new Error("Failed to establish RabbitMQ connection or channel");
        }
        return { connection, channel };
    }
    catch (err) {
        console.error("❌ Failed to connect to RabbitMQ:", err);
        throw err;
    }
}
async function closeRabbitMQ() {
    try {
        if (channel) {
            await channel.close();
        }
        if (connection) {
            await connection.close();
        }
        console.log("✅ RabbitMQ connection closed");
    }
    catch (err) {
        console.error("❌ Error closing RabbitMQ:", err);
    }
}
async function getChannel() {
    if (!channel) {
        const { channel: newChannel } = await connectRabbitMQ();
        return newChannel;
    }
    return channel;
}
