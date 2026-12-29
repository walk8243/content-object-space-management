import { loadWebServerConfig, type WebServerConfig } from "../../../../../lib/config.ts";
import { MAX_UPLOAD_SIZE_BYTES, isValidUuid } from "../../../../../lib/cosm-types.ts";

const UPSTREAM_TIMEOUT_MS = 15_000;
const MULTIPART_OVERHEAD_MARGIN_BYTES = 1024 * 1024;

export interface ObjectsRouteDependencies {
  readonly config?: WebServerConfig;
  readonly fetchImpl?: typeof fetch;
}

function jsonError(error: string, message: string, status: number): Response {
  return Response.json(
    {
      error,
      message,
      timestamp: new Date().toISOString(),
    },
    {
      status,
      headers: {
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
      },
    },
  );
}

function resolveDependencies(deps?: ObjectsRouteDependencies): {
  config: WebServerConfig;
  fetchImpl: typeof fetch;
} {
  return {
    config: deps?.config ?? loadWebServerConfig(),
    fetchImpl: deps?.fetchImpl ?? fetch,
  };
}

function resolveSafeJsonContentType(upstreamContentType: string | null): string {
  const raw = upstreamContentType?.trim() ?? "";
  const essence = raw.split(";")[0]?.trim().toLowerCase() ?? "";
  if (essence === "application/json" || essence.endsWith("+json")) {
    return raw;
  }
  return "application/json; charset=utf-8";
}

function buildUpstreamJsonResponse(body: string, status: number, upstreamContentType: string | null): Response {
  return new Response(body, {
    status,
    headers: {
      "Content-Type": resolveSafeJsonContentType(upstreamContentType),
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
    },
  });
}

export async function handleListObjects(
  _request: Request,
  spaceId: string,
  deps?: ObjectsRouteDependencies,
): Promise<Response> {
  if (!isValidUuid(spaceId)) {
    return jsonError("bad_request", "spaceId must be a valid UUID", 400);
  }

  let resolved;
  try {
    resolved = resolveDependencies(deps);
  } catch (error: unknown) {
    const message = error instanceof Error ? error.message : "Invalid server configuration";
    return jsonError("server_configuration_error", message, 502);
  }

  const targetUrl = `${resolved.config.ingestionApiUrl}/api/v1/spaces/${encodeURIComponent(spaceId)}/objects`;

  let upstream: Response;
  try {
    upstream = await resolved.fetchImpl(targetUrl, {
      method: "GET",
      headers: {
        Accept: "application/json",
      },
      cache: "no-store",
      signal: AbortSignal.timeout(UPSTREAM_TIMEOUT_MS),
    });
  } catch (error: unknown) {
    const detail = error instanceof Error ? error.message : "Unknown upstream error";
    return jsonError("upstream_unavailable", `Failed to reach Ingestion API: ${detail}`, 502);
  }

  const body = await upstream.text();
  return buildUpstreamJsonResponse(body, upstream.status, upstream.headers.get("content-type"));
}

export async function handleUploadObject(
  request: Request,
  spaceId: string,
  deps?: ObjectsRouteDependencies,
): Promise<Response> {
  if (!isValidUuid(spaceId)) {
    return jsonError("bad_request", "spaceId must be a valid UUID", 400);
  }

  const declaredLength = request.headers.get("content-length");
  if (declaredLength) {
    const parsedLength = Number(declaredLength);
    if (Number.isFinite(parsedLength) && parsedLength > MAX_UPLOAD_SIZE_BYTES + MULTIPART_OVERHEAD_MARGIN_BYTES) {
      return jsonError(
        "payload_too_large",
        `Uploaded payload exceeds maximum allowed size of ${MAX_UPLOAD_SIZE_BYTES} bytes`,
        413,
      );
    }
  }

  let formData: FormData;
  try {
    formData = await request.formData();
  } catch {
    return jsonError("bad_request", "Request body must be valid multipart/form-data", 400);
  }

  const entry = formData.get("file");
  if (!entry || typeof entry === "string" || entry.size <= 0) {
    return jsonError("bad_request", "Multipart 'file' part must be provided and non-empty", 400);
  }

  if (entry.size > MAX_UPLOAD_SIZE_BYTES) {
    return jsonError(
      "payload_too_large",
      `Uploaded file exceeds maximum allowed size of ${MAX_UPLOAD_SIZE_BYTES} bytes`,
      413,
    );
  }

  let resolved;
  try {
    resolved = resolveDependencies(deps);
  } catch (error: unknown) {
    const message = error instanceof Error ? error.message : "Invalid server configuration";
    return jsonError("server_configuration_error", message, 502);
  }

  const outbound = new FormData();
  const filename = entry instanceof File && entry.name.trim().length > 0 ? entry.name : "upload.bin";
  outbound.append("file", entry, filename);

  const targetUrl = `${resolved.config.ingestionApiUrl}/api/v1/spaces/${encodeURIComponent(spaceId)}/objects`;

  let upstream: Response;
  try {
    upstream = await resolved.fetchImpl(targetUrl, {
      method: "POST",
      body: outbound,
      headers: {
        Accept: "application/json",
      },
      cache: "no-store",
      signal: AbortSignal.timeout(UPSTREAM_TIMEOUT_MS),
    });
  } catch (error: unknown) {
    const detail = error instanceof Error ? error.message : "Unknown upstream error";
    return jsonError("upstream_unavailable", `Failed to reach Ingestion API: ${detail}`, 502);
  }

  const body = await upstream.text();
  return buildUpstreamJsonResponse(body, upstream.status, upstream.headers.get("content-type"));
}

export async function GET(
  request: Request,
  context: { params: Promise<{ spaceId: string }> },
): Promise<Response> {
  const { spaceId } = await context.params;
  return handleListObjects(request, spaceId);
}

export async function POST(
  request: Request,
  context: { params: Promise<{ spaceId: string }> },
): Promise<Response> {
  const { spaceId } = await context.params;
  return handleUploadObject(request, spaceId);
}
