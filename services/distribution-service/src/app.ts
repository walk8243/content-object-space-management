import { DEFAULT_CORS_ALLOWED_ORIGINS, DEFAULT_VERIFIED_BUCKET, type Config } from "./config";
import { BunSqlMediaMetadataRepository, type MediaMetadataRepository } from "./repository";
import { GcsHttpStorageReader, type VerifiedStorageReader } from "./storage";

const JSON_HEADERS = {
  "Content-Type": "application/json; charset=utf-8",
  "Cache-Control": "no-store",
} as const;

const READ_ONLY_METHODS = new Set(["GET", "HEAD"]);
const MEDIA_ROUTE_REGEX = /^\/api\/v1\/spaces\/([^/]+)\/objects\/([^/]+)\/types\/([^/]+)$/;
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TYPE_NAME_REGEX = /^[a-z0-9_]{1,64}$/;
const SAFE_INLINE_CONTENT_TYPES = new Set([
  "image/jpeg",
  "image/png",
  "image/webp",
  "video/mp4",
  "video/mp2t",
  "application/vnd.apple.mpegurl",
]);

export interface AppDependencies {
  readonly repository?: MediaMetadataRepository;
  readonly storage?: VerifiedStorageReader;
  readonly verifiedBucket?: string;
  readonly corsAllowedOrigins?: readonly string[];
  readonly onError?: (event: string, error: unknown, context?: Record<string, unknown>) => void;
}

function buildCorsHeaders(request: Request, allowedOrigins: readonly string[]): Record<string, string> {
  const origin = request.headers.get("origin");
  if (!origin) {
    return {};
  }
  if (allowedOrigins.includes("*")) {
    return {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Expose-Headers": "Content-Length, Content-Type, ETag",
    };
  }
  if (allowedOrigins.includes(origin)) {
    return {
      "Access-Control-Allow-Origin": origin,
      Vary: "Origin",
      "Access-Control-Expose-Headers": "Content-Length, Content-Type, ETag",
    };
  }
  return {};
}

function jsonResponse(
  body: unknown,
  status: number,
  method: string,
  extraHeaders?: Record<string, string>,
): Response {
  return new Response(method === "HEAD" ? null : JSON.stringify(body), {
    status,
    headers: {
      ...JSON_HEADERS,
      ...extraHeaders,
    },
  });
}

function safeDecodeSegment(segment: string): string | null {
  try {
    return decodeURIComponent(segment);
  } catch {
    return null;
  }
}

function sanitizeDispositionFilename(rawFilename: string | null, fallback: string): string {
  const candidate = (rawFilename ?? "").trim();
  const base = candidate.length > 0 ? candidate : fallback;
  const cleaned = base
    .replace(/[^a-zA-Z0-9._-]/g, "_")
    .replace(/_+/g, "_")
    .replace(/\.+/g, ".")
    .replace(/^[._]+|[._]+$/g, "");
  return cleaned.length > 0 ? cleaned.slice(0, 128) : fallback;
}

function resolveSafeContentType(dbContentType: string | null, storageContentType: string | null): string {
  const raw = dbContentType && dbContentType.trim().length > 0 ? dbContentType : storageContentType;
  if (!raw) {
    return "application/octet-stream";
  }
  const essence = raw.split(";")[0]?.trim().toLowerCase() ?? "";
  return SAFE_INLINE_CONTENT_TYPES.has(essence) ? essence : "application/octet-stream";
}

function isValidImmutableKey(
  key: string,
  spaceId: string,
  objectId: string,
  typeName: string,
  jobId: string,
): boolean {
  if (!UUID_REGEX.test(jobId) || key.startsWith("/") || key.includes("..") || key.includes("\\")) {
    return false;
  }
  const expectedPrefix = `${spaceId.toLowerCase()}/${objectId.toLowerCase()}/${typeName}/${jobId.toLowerCase()}/`;
  if (!key.startsWith(expectedPrefix)) {
    return false;
  }
  const filename = key.slice(expectedPrefix.length);
  return (
    filename.length > 0 &&
    filename === filename.trim() &&
    filename !== "." &&
    !filename.includes("/") &&
    !/[\x00-\x1f\x7f]/.test(filename)
  );
}

export async function handleRequest(request: Request, deps: AppDependencies = {}): Promise<Response> {
  const method = request.method.toUpperCase();
  const allowedOrigins = deps.corsAllowedOrigins ?? DEFAULT_CORS_ALLOWED_ORIGINS;
  const corsHeaders = buildCorsHeaders(request, allowedOrigins);

  if (!READ_ONLY_METHODS.has(method)) {
    return jsonResponse(
      {
        error: "method_not_allowed",
        message: "Distribution Service is read-only",
      },
      405,
      method,
      { Allow: "GET, HEAD", ...corsHeaders },
    );
  }

  const url = new URL(request.url);
  if (url.pathname === "/health") {
    return jsonResponse(
      {
        status: "ok",
        service: "distribution-service",
        mode: "read-only",
      },
      200,
      method,
      corsHeaders,
    );
  }

  const match = MEDIA_ROUTE_REGEX.exec(url.pathname);
  if (!match) {
    return jsonResponse({ error: "not_found" }, 404, method, corsHeaders);
  }

  const spaceId = safeDecodeSegment(match[1] ?? "");
  const objectId = safeDecodeSegment(match[2] ?? "");
  const typeName = safeDecodeSegment(match[3] ?? "");

  if (
    !spaceId ||
    !objectId ||
    !typeName ||
    !UUID_REGEX.test(spaceId) ||
    !UUID_REGEX.test(objectId) ||
    !TYPE_NAME_REGEX.test(typeName)
  ) {
    return jsonResponse(
      { error: "not_found", message: "Requested media is not available" },
      404,
      method,
      corsHeaders,
    );
  }

  if (!deps.repository || !deps.storage) {
    return jsonResponse(
      { error: "service_unavailable", message: "Media backends are not configured" },
      503,
      method,
      corsHeaders,
    );
  }

  let record;
  try {
    record = await deps.repository.findReadyObjectType(spaceId, objectId, typeName);
  } catch (error: unknown) {
    deps.onError?.("metadata_query_failed", error, { spaceId, objectId, typeName });
    return jsonResponse(
      { error: "metadata_unavailable", message: "Failed to query media metadata" },
      502,
      method,
      corsHeaders,
    );
  }

  if (!record) {
    return jsonResponse(
      { error: "not_found", message: "Requested media is not available" },
      404,
      method,
      corsHeaders,
    );
  }

  const verifiedBucket = deps.verifiedBucket ?? DEFAULT_VERIFIED_BUCKET;
  if (
    record.storageBucket !== verifiedBucket ||
    !isValidImmutableKey(record.storageObjectKey, spaceId, objectId, typeName, record.jobId)
  ) {
    deps.onError?.("media_path_rejected", new Error("Record failed Verified bucket or immutable path check"), {
      spaceId,
      objectId,
      typeName,
      jobId: record.jobId,
      storageBucket: record.storageBucket,
    });
    return jsonResponse(
      { error: "not_found", message: "Requested media is not available" },
      404,
      method,
      corsHeaders,
    );
  }

  const storageResult = await deps.storage.openObject(record.storageObjectKey, method as "GET" | "HEAD");
  if (storageResult.kind === "not_found") {
    return jsonResponse(
      { error: "not_found", message: "Requested media is not available" },
      404,
      method,
      corsHeaders,
    );
  }
  if (storageResult.kind === "error") {
    deps.onError?.("storage_fetch_failed", new Error(storageResult.message), {
      spaceId,
      objectId,
      typeName,
      jobId: record.jobId,
    });
    return jsonResponse(
      { error: "storage_unavailable", message: "Failed to retrieve media from storage" },
      502,
      method,
      corsHeaders,
    );
  }

  const headers = new Headers({
    "Content-Type": resolveSafeContentType(record.contentType, storageResult.contentType),
    "Content-Disposition": `inline; filename="${sanitizeDispositionFilename(record.filename, `${typeName}.bin`)}"`,
    ETag: `"${record.jobId}"`,
    "Cache-Control": "no-cache",
    "X-Content-Type-Options": "nosniff",
    ...corsHeaders,
  });

  const contentLength =
    storageResult.contentLength ?? (record.sizeBytes !== null ? String(record.sizeBytes) : null);
  if (contentLength !== null) {
    headers.set("Content-Length", contentLength);
  }

  return new Response(method === "HEAD" ? null : storageResult.body, {
    status: 200,
    headers,
  });
}

export function startServer(
  config: Pick<Config, "host" | "port"> & Partial<Omit<Config, "host" | "port">>,
  deps?: AppDependencies,
): { readonly server: Bun.Server<undefined>; readonly repository?: MediaMetadataRepository } {
  const repository =
    deps?.repository ??
    (config.databaseUrl ? new BunSqlMediaMetadataRepository(config.databaseUrl) : undefined);
  const storage =
    deps?.storage ??
    (config.storageBaseUrl && config.verifiedBucket
      ? new GcsHttpStorageReader(config.storageBaseUrl, config.verifiedBucket)
      : undefined);

  const resolvedDeps: AppDependencies = {
    repository,
    storage,
    verifiedBucket: deps?.verifiedBucket ?? config.verifiedBucket ?? DEFAULT_VERIFIED_BUCKET,
    corsAllowedOrigins: deps?.corsAllowedOrigins ?? config.corsAllowedOrigins ?? DEFAULT_CORS_ALLOWED_ORIGINS,
    onError: deps?.onError,
  };

  const server = Bun.serve({
    hostname: config.host,
    port: config.port,
    fetch: (request) => handleRequest(request, resolvedDeps),
  });

  return { server, repository };
}
