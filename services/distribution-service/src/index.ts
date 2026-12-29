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

function logError(event: string, error: unknown, details: Record<string, unknown> = {}): void {
  console.error(
    JSON.stringify({
      level: "error",
      service: "distribution-service",
      event,
      timestamp: new Date().toISOString(),
      error: error instanceof Error ? error.message : String(error),
      ...details,
    }),
  );
}

let config: ReturnType<typeof loadConfig>;
let started: ReturnType<typeof startServer>;
try {
  config = loadConfig();
  started = startServer(config, { onError: logError });
} catch (error: unknown) {
  logError("startup_failed", error);
  process.exit(1);
}

logInfo("server_started", {
  host: config.host,
  port: started.server.port,
  mode: "read-only",
  verifiedBucket: config.verifiedBucket,
  storageBaseUrl: config.storageBaseUrl,
});

let shuttingDown = false;

function registerShutdown(signal: NodeJS.Signals): void {
  process.once(signal, () => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    logInfo("shutdown_started", { signal });

    started.server
      .stop(false)
      .then(async () => {
        if (started.repository) {
          await started.repository.close();
        }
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
