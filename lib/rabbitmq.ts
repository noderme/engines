import amqp from "amqplib";

let connection: amqp.Connection | null = null;
let channel: amqp.Channel | null = null;

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost";

export async function connectRabbitMQ(): Promise<{
  connection: amqp.Connection;
  channel: amqp.Channel;
}> {
  try {
    if (!connection) {
      connection = (await amqp.connect(RABBITMQ_URL)) as any;
      console.log("✅ Connected to RabbitMQ");

      (connection as any).on("error", (err: Error) => {
        console.error("❌ RabbitMQ connection error:", err);
        connection = null;
      });

      (connection as any).on("close", () => {
        console.log("⚠️  RabbitMQ connection closed");
        connection = null;
      });
    }

    if (!channel && connection) {
      channel = await (connection as any).createChannel();
      console.log("✅ RabbitMQ channel created");
    }

    if (!connection || !channel) {
      throw new Error("Failed to establish RabbitMQ connection or channel");
    }

    return { connection, channel };
  } catch (err) {
    console.error("❌ Failed to connect to RabbitMQ:", err);
    throw err;
  }
}

export async function closeRabbitMQ(): Promise<void> {
  try {
    if (channel) {
      await channel.close();
    }
    if (connection) {
      await (connection as any).close();
    }
    console.log("✅ RabbitMQ connection closed");
  } catch (err) {
    console.error("❌ Error closing RabbitMQ:", err);
  }
}

export async function getChannel(): Promise<amqp.Channel> {
  if (!channel) {
    const { channel: newChannel } = await connectRabbitMQ();
    return newChannel;
  }
  return channel;
}
