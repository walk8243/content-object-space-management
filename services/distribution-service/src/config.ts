export const DEFAULT_HOST = "0.0.0.0";
export const DEFAULT_PORT = 8082;
export const DEFAULT_STORAGE_BASE_URL = "https://storage.googleapis.com";
export const DEFAULT_VERIFIED_BUCKET = "cosm-verified-local";
export const DEFAULT_CORS_ALLOWED_ORIGINS: readonly string[] = ["http://localhost:3000"];

export interface Config {
  readonly host: string;
  readonly port: number;
  readonly databaseUrl: string;
  readonly storageBaseUrl: string;
  readonly verifiedBucket: string;
  readonly corsAllowedOrigins: readonly string[];
}

export function normalizeBaseUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim();
  if (trimmed.length === 0) {
    throw new Error("Invalid base URL: must not be empty");
  }
  const withScheme =
    trimmed.startsWith("http://") || trimmed.startsWith("https://") ? trimmed : `http://${trimmed}`;
  // Validate syntax via URL parser
  const parsed = new URL(withScheme);
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error(`Invalid base URL protocol '${parsed.protocol}': expected http or https`);
  }
  let normalized = withScheme;
  while (normalized.endsWith("/")) {
    normalized = normalized.slice(0, -1);
  }
  return normalized;
}

function parsePort(rawPortValue: string, label: string): number {
  const rawPort = rawPortValue.trim();
  if (!/^\d+$/.test(rawPort)) {
    throw new Error(`Invalid ${label} value '${rawPortValue}': must be an integer between 1 and 65535`);
  }
  const port = Number(rawPort);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`Invalid ${label} value '${rawPortValue}': must be between 1 and 65535`);
  }
  return port;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): Config {
  const host = env.HOST === undefined ? DEFAULT_HOST : env.HOST.trim();
  if (host.length === 0) {
    throw new Error("Invalid HOST value: must not be empty");
  }

  const port = env.PORT !== undefined ? parsePort(env.PORT, "PORT") : DEFAULT_PORT;

  let databaseUrl: string;
  if (env.DATABASE_URL !== undefined) {
    const trimmed = env.DATABASE_URL.trim();
    if (!trimmed.startsWith("postgres://") && !trimmed.startsWith("postgresql://")) {
      throw new Error("Invalid DATABASE_URL value: must start with postgres:// or postgresql://");
    }
    databaseUrl = trimmed;
  } else {
    const pgHost = (env.POSTGRES_HOST ?? "localhost").trim();
    const pgPort = env.POSTGRES_PORT !== undefined ? parsePort(env.POSTGRES_PORT, "POSTGRES_PORT") : 5432;
    const pgDb = (env.POSTGRES_DB ?? "cosm").trim();
    const pgUser = (env.POSTGRES_USER ?? "cosm").trim();
    const pgPassword = env.POSTGRES_PASSWORD ?? "cosm_local_dev";
    if (pgHost.length === 0 || pgDb.length === 0 || pgUser.length === 0) {
      throw new Error("Invalid PostgreSQL connection settings: host, database, and user must not be empty");
    }
    const formattedHost = pgHost.includes(":") && !pgHost.startsWith("[") ? `[${pgHost}]` : pgHost;
    databaseUrl = `postgresql://${encodeURIComponent(pgUser)}:${encodeURIComponent(pgPassword)}@${formattedHost}:${pgPort}/${encodeURIComponent(pgDb)}`;
  }

  const storageBaseUrl =
    env.STORAGE_EMULATOR_HOST === undefined || env.STORAGE_EMULATOR_HOST.trim().length === 0
      ? DEFAULT_STORAGE_BASE_URL
      : normalizeBaseUrl(env.STORAGE_EMULATOR_HOST);

  const verifiedBucket =
    env.GCS_BUCKET_VERIFIED === undefined ? DEFAULT_VERIFIED_BUCKET : env.GCS_BUCKET_VERIFIED.trim();
  if (verifiedBucket.length === 0) {
    throw new Error("Invalid GCS_BUCKET_VERIFIED value: must not be empty");
  }

  const corsAllowedOrigins =
    env.COSM_CORS_ALLOWED_ORIGINS === undefined
      ? [...DEFAULT_CORS_ALLOWED_ORIGINS]
      : env.COSM_CORS_ALLOWED_ORIGINS.split(",")
          .map((origin) => origin.trim())
          .filter((origin) => origin.length > 0);

  return {
    host,
    port,
    databaseUrl,
    storageBaseUrl,
    verifiedBucket,
    corsAllowedOrigins,
  };
}
