import { loadWebServerConfig, type WebServerConfig } from "../../../lib/config.ts";
import {
  parseUpstreamSpaceItem,
  parseUpstreamSpacesList,
  validateCreateSpacePayload,
  type SpacesDirectoryResponse,
} from "../../../lib/cosm-types.ts";

const UPSTREAM_TIMEOUT_MS = 15_000;
const MAX_CREATE_SPACE_BODY_BYTES = 65_536;

export interface SpacesRouteDependencies {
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

function resolveDependencies(deps?: SpacesRouteDependencies): {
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

function isJsonRequestContentType(contentType: string | null): boolean {
  if (!contentType) {
    return false;
  }
  const essence = contentType.split(";")[0]?.trim().toLowerCase() ?? "";
  return essence === "application/json";
}

async function readBoundedRequestText(
  request: Request,
  maxBytes: number,
): Promise<
  | { readonly ok: true; readonly text: string }
  | { readonly ok: false; readonly reason: "too_large" | "read_error" }
> {
  if (!request.body) {
    return { ok: true, text: "" };
  }

  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      totalBytes += value.byteLength;
      if (totalBytes > maxBytes) {
        await reader.cancel().catch(() => undefined);
        return { ok: false, reason: "too_large" };
      }
      chunks.push(value);
    }
  } catch {
    return { ok: false, reason: "read_error" };
  }

  const merged = new Uint8Array(totalBytes);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { ok: true, text: new TextDecoder("utf-8").decode(merged) };
}

export async function handleListSpaces(
  request: Request,
  deps?: SpacesRouteDependencies,
): Promise<Response> {
  // Touch request.url outside try/catch so Next.js 16.5 cacheComponents prerender bails out cleanly.
  void request.url;

  let resolved;
  try {
    resolved = resolveDependencies(deps);
  } catch (error: unknown) {
    const message = error instanceof Error ? error.message : "Invalid server configuration";
    return jsonError("server_configuration_error", message, 502);
  }

  const targetUrl = `${resolved.config.ingestionApiUrl}/api/v1/spaces`;

  let upstream: Response;
  let body: string;
  try {
    upstream = await resolved.fetchImpl(targetUrl, {
      method: "GET",
      headers: {
        Accept: "application/json",
      },
      cache: "no-store",
      signal: AbortSignal.timeout(UPSTREAM_TIMEOUT_MS),
    });
    body = await upstream.text();
  } catch (error: unknown) {
    const detail = error instanceof Error ? error.message : "Unknown upstream error";
    return jsonError("upstream_unavailable", `Failed to reach Ingestion API: ${detail}`, 502);
  }

  if (!upstream.ok) {
    if (upstream.status < 400 || upstream.status > 599) {
      return jsonError(
        "invalid_upstream_response",
        `Ingestion API returned unexpected status ${upstream.status}`,
        502,
      );
    }
    return new Response(body, {
      status: upstream.status,
      headers: {
        "Content-Type": resolveSafeJsonContentType(upstream.headers.get("content-type")),
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
      },
    });
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    return jsonError(
      "invalid_upstream_response",
      "Ingestion API returned an invalid Space list payload",
      502,
    );
  }

  const spaces = parseUpstreamSpacesList(parsed);
  if (spaces === null) {
    return jsonError(
      "invalid_upstream_response",
      "Ingestion API returned an invalid Space list payload",
      502,
    );
  }

  const payload: SpacesDirectoryResponse = {
    defaultSpaceId: resolved.config.defaultSpaceId,
    spaces,
  };

  return Response.json(payload, {
    status: 200,
    headers: {
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
    },
  });
}

export async function handleCreateSpace(
  request: Request,
  deps?: SpacesRouteDependencies,
): Promise<Response> {
  // Touch request.url outside try/catch so Next.js 16.5 cacheComponents prerender bails out cleanly.
  void request.url;

  if (!isJsonRequestContentType(request.headers.get("content-type"))) {
    return jsonError(
      "unsupported_media_type",
      "Content-Type must be application/json",
      415,
    );
  }

  const declaredLength = request.headers.get("content-length");
  if (declaredLength) {
    const parsedLength = Number(declaredLength);
    if (Number.isFinite(parsedLength) && parsedLength > MAX_CREATE_SPACE_BODY_BYTES) {
      return jsonError(
        "payload_too_large",
        `Request body exceeds maximum allowed size of ${MAX_CREATE_SPACE_BODY_BYTES} bytes`,
        413,
      );
    }
  }

  const bodyRead = await readBoundedRequestText(request, MAX_CREATE_SPACE_BODY_BYTES);
  if (!bodyRead.ok) {
    if (bodyRead.reason === "too_large") {
      return jsonError(
        "payload_too_large",
        `Request body exceeds maximum allowed size of ${MAX_CREATE_SPACE_BODY_BYTES} bytes`,
        413,
      );
    }
    return jsonError("bad_request", "Failed to read request body", 400);
  }
  const rawBody = bodyRead.text;

  let parsedPayload: unknown;
  try {
    parsedPayload = JSON.parse(rawBody);
  } catch {
    return jsonError("bad_request", "Request body must be valid JSON", 400);
  }

  const validation = validateCreateSpacePayload(parsedPayload);
  if (!validation.data) {
    return jsonError("bad_request", validation.error ?? "Invalid Space creation payload", 400);
  }

  let resolved;
  try {
    resolved = resolveDependencies(deps);
  } catch (error: unknown) {
    const message = error instanceof Error ? error.message : "Invalid server configuration";
    return jsonError("server_configuration_error", message, 502);
  }

  const targetUrl = `${resolved.config.ingestionApiUrl}/api/v1/spaces`;

  let upstream: Response;
  let body: string;
  try {
    upstream = await resolved.fetchImpl(targetUrl, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json",
      },
      body: JSON.stringify(validation.data),
      cache: "no-store",
      signal: AbortSignal.timeout(UPSTREAM_TIMEOUT_MS),
    });
    body = await upstream.text();
  } catch (error: unknown) {
    const detail = error instanceof Error ? error.message : "Unknown upstream error";
    return jsonError("upstream_unavailable", `Failed to reach Ingestion API: ${detail}`, 502);
  }

  if (!upstream.ok) {
    if (upstream.status < 400 || upstream.status > 599) {
      return jsonError(
        "invalid_upstream_response",
        `Ingestion API returned unexpected status ${upstream.status}`,
        502,
      );
    }
    return new Response(body, {
      status: upstream.status,
      headers: {
        "Content-Type": resolveSafeJsonContentType(upstream.headers.get("content-type")),
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
      },
    });
  }

  let parsedCreated: unknown;
  try {
    parsedCreated = JSON.parse(body);
  } catch {
    return jsonError(
      "invalid_upstream_response",
      "Ingestion API returned an invalid Space payload",
      502,
    );
  }

  const createdSpace = parseUpstreamSpaceItem(parsedCreated);
  if (!createdSpace) {
    return jsonError(
      "invalid_upstream_response",
      "Ingestion API returned an invalid Space payload",
      502,
    );
  }

  return Response.json(createdSpace, {
    status: upstream.status,
    headers: {
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
    },
  });
}

export async function GET(request: Request): Promise<Response> {
  return handleListSpaces(request);
}

export async function POST(request: Request): Promise<Response> {
  return handleCreateSpace(request);
}
