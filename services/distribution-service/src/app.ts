import type { Config } from "./config";

const JSON_HEADERS = {
  "Content-Type": "application/json; charset=utf-8",
  "Cache-Control": "no-store",
} as const;

const READ_ONLY_METHODS = new Set(["GET", "HEAD"]);

function jsonResponse(body: unknown, status: number, method: string, extraHeaders?: Record<string, string>): Response {
  return new Response(method === "HEAD" ? null : JSON.stringify(body), {
    status,
    headers: {
      ...JSON_HEADERS,
      ...extraHeaders,
    },
  });
}

export function handleRequest(request: Request): Response {
  const method = request.method.toUpperCase();
  if (!READ_ONLY_METHODS.has(method)) {
    return jsonResponse(
      {
        error: "method_not_allowed",
        message: "Distribution Service is read-only",
      },
      405,
      method,
      { Allow: "GET, HEAD" },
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
    );
  }

  return jsonResponse({ error: "not_found" }, 404, method);
}

export function startServer(config: Config): Bun.Server<undefined> {
  return Bun.serve({
    hostname: config.host,
    port: config.port,
    fetch: handleRequest,
  });
}
