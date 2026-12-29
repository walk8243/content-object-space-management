import { loadWebServerConfig, type WebServerConfig } from "../../../../../../lib/config.ts";
import { isValidTypeName, isValidUuid } from "../../../../../../lib/cosm-types.ts";

const UPSTREAM_TIMEOUT_MS = 15_000;
const FORWARDED_RESPONSE_HEADERS = [
  "content-type",
  "content-length",
  "content-disposition",
  "etag",
  "cache-control",
  "x-content-type-options",
] as const;
const SAFE_MEDIA_CONTENT_TYPES = new Set([
  "image/jpeg",
  "image/png",
  "image/webp",
  "video/mp4",
  "video/mp2t",
  "application/vnd.apple.mpegurl",
  "application/octet-stream",
]);

export interface MediaRouteParams {
  readonly spaceId: string;
  readonly objectId: string;
  readonly typeName: string;
}

export interface MediaRouteDependencies {
  readonly config?: WebServerConfig;
  readonly fetchImpl?: typeof fetch;
}

function jsonError(error: string, message: string, status: number, method: string): Response {
  return new Response(
    method === "HEAD"
      ? null
      : JSON.stringify({
          error,
          message,
          timestamp: new Date().toISOString(),
        }),
    {
      status,
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
      },
    },
  );
}

function resolveDependencies(deps?: MediaRouteDependencies): {
  config: WebServerConfig;
  fetchImpl: typeof fetch;
} {
  return {
    config: deps?.config ?? loadWebServerConfig(),
    fetchImpl: deps?.fetchImpl ?? fetch,
  };
}

export async function handleProxyMedia(
  request: Request,
  params: MediaRouteParams,
  deps?: MediaRouteDependencies,
): Promise<Response> {
  const method = request.method.toUpperCase() === "HEAD" ? "HEAD" : "GET";
  const { spaceId, objectId, typeName } = params;

  if (!isValidUuid(spaceId) || !isValidUuid(objectId) || !isValidTypeName(typeName)) {
    return jsonError("not_found", "Requested media is not available", 404, method);
  }

  let resolved;
  try {
    resolved = resolveDependencies(deps);
  } catch (error: unknown) {
    const message = error instanceof Error ? error.message : "Invalid server configuration";
    return jsonError("server_configuration_error", message, 502, method);
  }

  const targetUrl =
    `${resolved.config.distributionServiceUrl}/api/v1/spaces/${encodeURIComponent(spaceId)}` +
    `/objects/${encodeURIComponent(objectId)}/types/${encodeURIComponent(typeName)}`;

  const requestHeaders = new Headers();
  const ifNoneMatch = request.headers.get("if-none-match");
  if (ifNoneMatch && ifNoneMatch.length <= 1024 && !/[\r\n]/.test(ifNoneMatch)) {
    requestHeaders.set("if-none-match", ifNoneMatch);
  }

  let upstream: Response;
  try {
    upstream = await resolved.fetchImpl(targetUrl, {
      method,
      headers: requestHeaders,
      cache: "no-store",
      signal: AbortSignal.timeout(UPSTREAM_TIMEOUT_MS),
    });
  } catch (error: unknown) {
    const detail = error instanceof Error ? error.message : "Unknown upstream error";
    return jsonError("upstream_unavailable", `Failed to reach Distribution Service: ${detail}`, 502, method);
  }

  const responseHeaders = new Headers();
  for (const headerName of FORWARDED_RESPONSE_HEADERS) {
    const value = upstream.headers.get(headerName);
    if (value !== null) {
      responseHeaders.set(headerName, value);
    }
  }
  if (upstream.ok) {
    const rawContentType = responseHeaders.get("content-type") ?? "";
    const essence = rawContentType.split(";")[0]?.trim().toLowerCase() ?? "";
    if (!SAFE_MEDIA_CONTENT_TYPES.has(essence)) {
      responseHeaders.set("content-type", "application/octet-stream");
    }
  }
  if (!responseHeaders.has("cache-control")) {
    responseHeaders.set("cache-control", upstream.ok ? "no-cache" : "no-store");
  }
  if (!responseHeaders.has("x-content-type-options")) {
    responseHeaders.set("x-content-type-options", "nosniff");
  }

  const shouldOmitBody = method === "HEAD" || upstream.status === 204 || upstream.status === 304;
  if (shouldOmitBody && upstream.body) {
    await upstream.body.cancel();
  }
  return new Response(shouldOmitBody ? null : upstream.body, {
    status: upstream.status,
    headers: responseHeaders,
  });
}

export async function GET(
  request: Request,
  context: { params: Promise<MediaRouteParams> },
): Promise<Response> {
  const params = await context.params;
  return handleProxyMedia(request, params);
}

export async function HEAD(
  request: Request,
  context: { params: Promise<MediaRouteParams> },
): Promise<Response> {
  const params = await context.params;
  return handleProxyMedia(request, params);
}
