"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.startProcessMatchesConsumer = startProcessMatchesConsumer;
const db_1 = require("../lib/db");
const amqplib_1 = __importDefault(require("amqplib"));
/* -------------------- HELPERS -------------------- */
function parseTraits(raw) {
    if (!raw)
        return [];
    try {
        const parsed = JSON.parse(raw);
        if (Array.isArray(parsed))
            return parsed.map((t) => t.toLowerCase().trim());
    }
    catch { }
    return [];
}
function parseEmbedding(raw) {
    if (!raw)
        return [];
    try {
        const parsed = JSON.parse(raw);
        if (Array.isArray(parsed))
            return parsed.map(Number);
    }
    catch { }
    return [];
}
function cosineSimilarity(a, b) {
    if (!a.length || !b.length || a.length !== b.length)
        return 0;
    let dot = 0, normA = 0, normB = 0;
    for (let i = 0; i < a.length; i++) {
        dot += a[i] * b[i];
        normA += a[i] * a[i];
        normB += b[i] * b[i];
    }
    normA = Math.sqrt(normA);
    normB = Math.sqrt(normB);
    if (!normA || !normB)
        return 0;
    return dot / (normA * normB);
}
function embeddingScore(a, b) {
    const score = cosineSimilarity(a, b);
    return Math.round(Math.max(0, score) * 100);
}
function wordSimilarity(a, b) {
    if (a === b)
        return 1;
    if (a.includes(b) || b.includes(a))
        return 0.8;
    return 0;
}
function fuzzyMatchScore(listA, listB) {
    if (!listA.length || !listB.length)
        return 0;
    let total = 0;
    for (const a of listA) {
        let best = 0;
        for (const b of listB)
            best = Math.max(best, wordSimilarity(a, b));
        total += best;
    }
    return Math.round((total / listA.length) * 100);
}
function isAttracted(A, B) {
    if (!A.gender || !A.sexual_orientation)
        return false;
    const genderA = A.gender.toLowerCase();
    const genderB = B.gender?.toLowerCase();
    const orientation = A.sexual_orientation.toLowerCase();
    if (!genderB)
        return false;
    if (orientation === "straight")
        return genderA !== genderB;
    if (orientation === "gay" || orientation === "lesbian")
        return genderA === genderB;
    if (orientation === "bisexual")
        return true;
    return false;
}
/* -------------------- MATCH PROCESSING -------------------- */
async function processMatchesForCity(cityId) {
    // Fetch all users in the city
    const { rows: users } = await db_1.pool.query("SELECT * FROM users WHERE city_id = $1", [cityId]);
    if (!users.length) {
        console.log(`No users found in city ${cityId}`);
        return;
    }
    // Start a transaction
    const client = await db_1.pool.connect();
    try {
        await client.query("BEGIN");
        // Clear old matches for this city
        await client.query(`DELETE FROM matches WHERE user_id IN (SELECT id FROM users WHERE city_id = $1)`, [cityId]);
        // Generate matches
        for (let i = 0; i < users.length; i++) {
            for (let j = i + 1; j < users.length; j++) {
                const A = users[i];
                const B = users[j];
                if (!isAttracted(A, B) || !isAttracted(B, A))
                    continue;
                const A_self = parseTraits(A.self_traits);
                const A_desired = parseTraits(A.desired_traits);
                const B_self = parseTraits(B.self_traits);
                const B_desired = parseTraits(B.desired_traits);
                const A_self_emb = parseEmbedding(A.self_embedding);
                const B_self_emb = parseEmbedding(B.self_embedding);
                const A_desired_emb = parseEmbedding(A.desired_embedding);
                const B_desired_emb = parseEmbedding(B.desired_embedding);
                const characterCompatibility = fuzzyMatchScore(A_self, B_self);
                const desiredCompatibility = fuzzyMatchScore(A_desired, B_desired);
                const myPerspective = fuzzyMatchScore(A_self, B_desired);
                const theirPerspective = fuzzyMatchScore(B_self, A_desired);
                const embeddingCharacter = embeddingScore(A_self_emb, B_self_emb);
                const embeddingDesire = embeddingScore(A_self_emb, B_desired_emb);
                const embeddingCompatibility = Math.round((embeddingCharacter + embeddingDesire) / 2);
                const totalCompatibility = Math.round(characterCompatibility * 0.25 +
                    desiredCompatibility * 0.15 +
                    myPerspective * 0.15 +
                    theirPerspective * 0.15 +
                    embeddingCompatibility * 0.3);
                const commonTraits = A_self.filter((t) => B_self.some((b) => wordSimilarity(t, b) > 0.7));
                const insertQuery = `
          INSERT INTO matches
          (user_id, matched_user_id, totalCompatibility,
           characterCompatibility, desiredCompatibility,
           embeddingCompatibility,
           myPerspective, theirPerspective,
           iHaveWhatTheyWant, theyHaveWhatIWant, common_traits)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
          ON CONFLICT (user_id, matched_user_id) DO UPDATE SET
            totalCompatibility = EXCLUDED.totalCompatibility,
            characterCompatibility = EXCLUDED.characterCompatibility,
            desiredCompatibility = EXCLUDED.desiredCompatibility,
            embeddingCompatibility = EXCLUDED.embeddingCompatibility,
            myPerspective = EXCLUDED.myPerspective,
            theirPerspective = EXCLUDED.theirPerspective,
            iHaveWhatTheyWant = EXCLUDED.iHaveWhatTheyWant,
            theyHaveWhatIWant = EXCLUDED.theyHaveWhatIWant,
            common_traits = EXCLUDED.common_traits
        `;
                // Insert A -> B
                await client.query(insertQuery, [
                    A.id,
                    B.id,
                    totalCompatibility,
                    characterCompatibility,
                    desiredCompatibility,
                    embeddingCompatibility,
                    myPerspective,
                    theirPerspective,
                    JSON.stringify(B_desired.filter((t) => A_self.some((a) => wordSimilarity(a, t) > 0.7))),
                    JSON.stringify(A_desired.filter((t) => B_self.some((b) => wordSimilarity(b, t) > 0.7))),
                    JSON.stringify(commonTraits),
                ]);
                // Insert B -> A
                await client.query(insertQuery, [
                    B.id,
                    A.id,
                    totalCompatibility,
                    characterCompatibility,
                    desiredCompatibility,
                    embeddingCompatibility,
                    theirPerspective,
                    myPerspective,
                    JSON.stringify(A_desired.filter((t) => B_self.some((b) => wordSimilarity(b, t) > 0.7))),
                    JSON.stringify(B_desired.filter((t) => A_self.some((a) => wordSimilarity(a, t) > 0.7))),
                    JSON.stringify(commonTraits),
                ]);
            }
        }
        await client.query("COMMIT");
        console.log(`Successfully processed matches for city ${cityId}`);
    }
    catch (err) {
        await client.query("ROLLBACK");
        console.error(`Error processing matches for city ${cityId}:`, err);
        throw err;
    }
    finally {
        client.release();
    }
}
async function startProcessMatchesConsumer() {
    const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost";
    const QUEUE_NAME = "processMatches";
    try {
        const connection = await amqplib_1.default.connect(RABBITMQ_URL);
        const channel = await connection.createChannel();
        // Declare the queue
        await channel.assertQueue(QUEUE_NAME, { durable: true });
        // Set prefetch count to process one message at a time
        await channel.prefetch(1);
        console.log(`Listening for messages on queue: ${QUEUE_NAME}`);
        // Consume messages
        channel.consume(QUEUE_NAME, async (msg) => {
            if (!msg)
                return;
            try {
                const content = msg.content.toString();
                const payload = JSON.parse(content);
                console.log(`Processing matches for cityId: ${payload.cityId}`);
                // Process the matches
                await processMatchesForCity(payload.cityId);
                // Acknowledge the message
                channel.ack(msg);
                console.log(`Message acknowledged for cityId: ${payload.cityId}`);
            }
            catch (err) {
                console.error("Error processing message:", err);
                // Reject and requeue the message if processing fails
                channel.nack(msg, false, true);
            }
        });
        console.log("🚀 Match service is running...");
        // Handle connection errors
        connection.on("error", (err) => {
            console.error("RabbitMQ connection error:", err);
            process.exit(1);
        });
        connection.on("close", () => {
            console.log("RabbitMQ connection closed");
            process.exit(1);
        });
    }
    catch (err) {
        console.error("Failed to start RabbitMQ consumer:", err);
        process.exit(1);
    }
}
