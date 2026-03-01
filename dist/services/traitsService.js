"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.traitsService = traitsService;
exports.setupGracefulShutdown = setupGracefulShutdown;
const db_1 = require("../lib/db");
const ollama_1 = require("../lib/ollama");
const rabbitmq_1 = require("../lib/rabbitmq");
const amqplib_1 = __importDefault(require("amqplib"));
const QUEUE_NAME = "traits";
async function publishToProcessMatchesQueue(userId) {
    const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost";
    const QUEUE_NAME = "processMatches";
    let connection;
    let channel;
    try {
        connection = await amqplib_1.default.connect(RABBITMQ_URL);
        channel = await connection.createChannel();
        // Declare the queue
        await channel.assertQueue(QUEUE_NAME, { durable: true });
        // Get the user's city_id from the database
        const { rows } = await db_1.pool.query("SELECT city_id FROM users WHERE id = $1", [
            userId,
        ]);
        if (!rows.length) {
            throw new Error(`User ${userId} not found`);
        }
        const cityId = rows[0].city_id;
        // Create the message payload
        const message = JSON.stringify({
            cityId,
            triggeredByUserId: userId,
            timestamp: new Date().toISOString(),
        });
        // Send the message to the queue
        channel.sendToQueue(QUEUE_NAME, Buffer.from(message), { persistent: true });
        console.log(`✅ Published processMatches message for city ${cityId} (triggered by user ${userId})`);
    }
    catch (err) {
        console.error(`Error publishing to processMatches queue:`, err);
        throw err;
    }
    finally {
        if (channel)
            await channel.close();
        if (connection)
            await connection.close();
    }
}
/* -------------------- HELPERS -------------------- */
function extractJSON(raw) {
    const firstBrace = raw.indexOf("{");
    const lastBrace = raw.lastIndexOf("}");
    if (firstBrace === -1 || lastBrace === -1)
        throw new Error("No JSON object found in LLM output");
    return JSON.parse(raw.slice(firstBrace, lastBrace + 1));
}
function safeArray(arr) {
    if (!Array.isArray(arr))
        return [];
    return arr
        .filter((t) => typeof t === "string")
        .map((t) => t.toLowerCase().trim());
}
async function generateTraitsForStory(story) {
    const prompt = `
You are a dating profile analyzer.
Extract personality and physical traits from the user's story.
Return ONLY valid JSON:
{
  "selfTraits": ["trait1", "trait2"],
  "desiredTraits": ["trait1", "trait2"]
}
Rules:
- 10–15 traits each
- lowercase only
- single words or hyphenated phrases
- no explanations
- no extra text
Story:
"""${story}"""
`;
    const raw = await (0, ollama_1.execOllamaPrompt)(prompt);
    try {
        const parsed = extractJSON(raw);
        return {
            selfTraits: safeArray(parsed.selfTraits),
            desiredTraits: safeArray(parsed.desiredTraits),
        };
    }
    catch (err) {
        console.warn("LLM JSON parse failed:", raw);
        return { selfTraits: [], desiredTraits: [] };
    }
}
async function processTraitsMessage(userId) {
    try {
        const result = await db_1.pool.query("SELECT id, story FROM users WHERE id = $1", [
            userId,
        ]);
        const user = result.rows[0];
        if (!user) {
            return { success: false, error: "User not found" };
        }
        const { selfTraits, desiredTraits } = await generateTraitsForStory(user.story);
        if (!selfTraits.length || !desiredTraits.length) {
            return { success: false, error: "Empty traits generated" };
        }
        const selfEmbedding = await (0, ollama_1.generateEmbedding)(selfTraits.join(" "));
        const desiredEmbedding = await (0, ollama_1.generateEmbedding)(desiredTraits.join(" "));
        await db_1.pool.query(`UPDATE users SET self_traits = $1, desired_traits = $2, self_embedding = $3, desired_embedding = $4 WHERE id = $5`, [
            JSON.stringify(selfTraits),
            JSON.stringify(desiredTraits),
            JSON.stringify(selfEmbedding),
            JSON.stringify(desiredEmbedding),
            user.id,
        ]);
        console.log(`✅ Traits generated and stored for user ${userId}`);
        return { success: true };
    }
    catch (err) {
        console.error(`❌ Error processing traits for user ${userId}:`, err);
        return {
            success: false,
            error: err instanceof Error ? err.message : "Unknown error",
        };
    }
}
/* -------------------- QUEUE CONSUMER -------------------- */
async function traitsService() {
    try {
        const { channel } = await (0, rabbitmq_1.connectRabbitMQ)();
        // Ensure queue exists
        await channel.assertQueue(QUEUE_NAME, { durable: true });
        console.log(`✅ Listening on queue: ${QUEUE_NAME}`);
        // Set prefetch to 1 for fair distribution
        await channel.prefetch(1);
        // Start consuming messages
        channel.consume(QUEUE_NAME, async (msg) => {
            if (!msg)
                return;
            try {
                const payload = JSON.parse(msg.content.toString());
                const userId = payload.id;
                console.log(`📨 Processing message for user ${userId}`);
                const result = await processTraitsMessage(userId);
                if (result.success) {
                    await publishToProcessMatchesQueue(String(userId));
                    // Acknowledge successful processing
                    channel.ack(msg);
                }
                else {
                    // Nack and requeue on failure
                    console.warn(`⚠️  Failed to process user ${userId}: ${result.error}`);
                    channel.nack(msg, false, true);
                }
            }
            catch (err) {
                console.error("❌ Error parsing message:", err);
                // Nack and requeue if JSON parsing fails
                channel.nack(msg, false, true);
            }
        });
        // Keep the service running
        console.log("🚀 Traits service is running...");
    }
    catch (err) {
        console.error("❌ Fatal error in traitsService:", err);
        process.exit(1);
    }
}
/* -------------------- OPTIONAL: GRACEFUL SHUTDOWN -------------------- */
function setupGracefulShutdown() {
    process.on("SIGINT", async () => {
        console.log("\n🛑 Shutting down gracefully...");
        const channel = await (0, rabbitmq_1.getChannel)();
        await channel.close();
        process.exit(0);
    });
}
