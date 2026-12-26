import { startServer } from "./app";
import { loadConfig } from "./config";

function logInfo(event: string, details: Record<string, unknown> = {}): void {
  console.log(
    JSON.stringify({
      level: "info",
      service: "distribution-service",
      event,
      timestamp: new Date().toISOString(),
      ...details,
    }),
  );
}

function logError(event: string, error: unknown): void {
  console.error(
    JSON.stringify({
      level: "error",
      service: "distribution-service",
      event,
      timestamp: new Date().toISOString(),
      error: error instanceof Error ? error.message : String(error),
    }),
  );
}

let config: ReturnType<typeof loadConfig>;
let server: ReturnType<typeof startServer>;
try {
  config = loadConfig();
  server = startServer(config);
} catch (error: unknown) {
  logError("startup_failed", error);
  process.exit(1);
}

logInfo("server_started", {
  host: config.host,
  port: server.port,
  mode: "read-only",
});

let shuttingDown = false;

function registerShutdown(signal: NodeJS.Signals): void {
  process.once(signal, () => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    logInfo("shutdown_started", { signal });

    server
      .stop(false)
      .then(() => {
        logInfo("shutdown_complete", { signal });
        process.exit(0);
      })
      .catch((error: unknown) => {
        logError("shutdown_failed", error);
        process.exit(1);
      });
  });
}

registerShutdown("SIGINT");
registerShutdown("SIGTERM");
