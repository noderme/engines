import express, { Application, Request, Response, NextFunction } from "express";
import cors from "cors";
import morgan from "morgan";

const app: Application = express();

// ====================
// Middlewares
// ====================
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(morgan("dev"));

app.use((req: Request, res: Response) => {
  res.status(404).json({
    success: false,
    message: "Route not found",
  });
});

import { traitsService, setupGracefulShutdown } from "./services/traitsService";

import { startProcessMatchesConsumer } from "./services/matchService";

// Start the traits service as a background job
traitsService().catch((err) => {
  console.error("Failed to start traits service:", err);
  process.exit(1);
});

startProcessMatchesConsumer().catch((err) => {
  console.error("Failed to start traits service:", err);
  process.exit(1);
});

// Optional: Setup graceful shutdown
setupGracefulShutdown();

// ... rest of your Express setup

// ====================
// Global Error Handler
// ====================
app.use((err: any, req: Request, res: Response, next: NextFunction) => {
  console.error(err.stack);

  res.status(err.status || 500).json({
    success: false,
    message: err.message || "Internal Server Error",
  });
});

app.listen(4000, () => {
  console.log("server running");
});

export default app;
