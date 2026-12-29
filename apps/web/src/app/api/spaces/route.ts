import { loadWebServerConfig, type WebServerConfig } from "../../../lib/config.ts";
import { parseUpstreamSpacesList, type SpacesDirectoryResponse } from "../../../lib/cosm-types.ts";

const UPSTREAM_TIMEOUT_MS = 15_000;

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

export async function GET(request: Request): Promise<Response> {
  return handleListSpaces(request);
}
