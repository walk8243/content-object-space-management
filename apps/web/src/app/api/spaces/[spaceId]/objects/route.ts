import { loadWebServerConfig, type WebServerConfig } from "../../../../../lib/config.ts";
import { isValidUuid } from "../../../../../lib/cosm-types.ts";

const UPSTREAM_TIMEOUT_MS = 15_000;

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
  request: Request,
  spaceId: string,
  deps?: ObjectsRouteDependencies,
): Promise<Response> {
  // Touch request.url outside try/catch so Next.js 16.5 cacheComponents prerender bails out cleanly.
  void request.url;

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

export async function GET(
  request: Request,
  context: { params: Promise<{ spaceId: string }> },
): Promise<Response> {
  const { spaceId } = await context.params;
  return handleListObjects(request, spaceId);
}
