"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = __importDefault(require("express"));
const cors_1 = __importDefault(require("cors"));
const morgan_1 = __importDefault(require("morgan"));
const app = (0, express_1.default)();
// ====================
// Middlewares
// ====================
app.use((0, cors_1.default)());
app.use(express_1.default.json());
app.use(express_1.default.urlencoded({ extended: true }));
app.use((0, morgan_1.default)("dev"));
app.use((req, res) => {
    res.status(404).json({
        success: false,
        message: "Route not found",
    });
});
const traitsService_1 = require("./services/traitsService");
const matchService_1 = require("./services/matchService");
// Start the traits service as a background job
(0, traitsService_1.traitsService)().catch((err) => {
    console.error("Failed to start traits service:", err);
    process.exit(1);
});
(0, matchService_1.startProcessMatchesConsumer)().catch((err) => {
    console.error("Failed to start traits service:", err);
    process.exit(1);
});
// Optional: Setup graceful shutdown
(0, traitsService_1.setupGracefulShutdown)();
// ... rest of your Express setup
// ====================
// Global Error Handler
// ====================
app.use((err, req, res, next) => {
    console.error(err.stack);
    res.status(err.status || 500).json({
        success: false,
        message: err.message || "Internal Server Error",
    });
});
app.listen(4000, () => {
    console.log("server running");
});
exports.default = app;
