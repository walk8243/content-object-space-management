import { isValidUuid } from "./cosm-types.ts";

export const DEFAULT_SPACE_ID = "00000000-0000-0000-0000-000000000001";
export const DEFAULT_INGESTION_API_URL = "http://localhost:8080";
export const DEFAULT_DISTRIBUTION_SERVICE_URL = "http://localhost:8082";

export interface WebServerConfig {
  readonly ingestionApiUrl: string;
  readonly distributionServiceUrl: string;
  readonly defaultSpaceId: string;
}

export function normalizeServiceUrl(raw: string | undefined, fallback: string, envName: string): string {
  const candidate = (raw ?? "").trim();
  const value = candidate.length > 0 ? candidate : fallback;

  let parsed: URL;
  try {
    parsed = new URL(value);
  } catch {
    throw new Error(`${envName} must be a valid HTTP(S) URL: "${value}"`);
  }

  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error(`${envName} must use http or https protocol: "${value}"`);
  }
  if (parsed.search.length > 0 || parsed.hash.length > 0) {
    throw new Error(`${envName} must not contain query parameters or hash fragments: "${value}"`);
  }

  return parsed.toString().replace(/\/+$/, "");
}

export function loadWebServerConfig(
  env: Record<string, string | undefined> = process.env,
): WebServerConfig {
  const ingestionApiUrl = normalizeServiceUrl(
    env.INGESTION_API_URL,
    DEFAULT_INGESTION_API_URL,
    "INGESTION_API_URL",
  );
  const distributionServiceUrl = normalizeServiceUrl(
    env.DISTRIBUTION_SERVICE_URL,
    DEFAULT_DISTRIBUTION_SERVICE_URL,
    "DISTRIBUTION_SERVICE_URL",
  );
  const rawSpaceId = (env.COSM_DEFAULT_SPACE_ID ?? "").trim();
  const defaultSpaceId = rawSpaceId.length > 0 ? rawSpaceId : DEFAULT_SPACE_ID;
  if (!isValidUuid(defaultSpaceId)) {
    throw new Error(`COSM_DEFAULT_SPACE_ID must be a valid UUID: "${defaultSpaceId}"`);
  }

  return {
    ingestionApiUrl,
    distributionServiceUrl,
    defaultSpaceId,
  };
}
