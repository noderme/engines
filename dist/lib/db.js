"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.pool = void 0;
// lib/db.ts
const pg_1 = require("pg");
// Use environment variable or fallback
const DATABASE_URL = process.env.DATABASE_URL ||
    "postgres://postgres:supersecret@localhost:5432/feelings";
// Create or reuse pool
const pool = global.pgPool ||
    new pg_1.Pool({
        connectionString: DATABASE_URL,
        max: 20, // max 20 connections
        idleTimeoutMillis: 30000, // close idle clients after 30s
        connectionTimeoutMillis: 2000, // return error if connection takes >2s
    });
exports.pool = pool;
// Assign singleton for hot reload
if (!global.pgPool)
    global.pgPool = pool;
