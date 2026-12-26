import { describe, expect, test } from "bun:test";
import { handleRequest, startServer } from "./app";
import { DEFAULT_HOST, DEFAULT_PORT, loadConfig } from "./config";

describe("handleRequest", () => {
  test("GET /health returns 200 OK with read-only status JSON and no-store header", async () => {
    const response = handleRequest(new Request("http://localhost:8082/health", { method: "GET" }));

    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toBe("application/json; charset=utf-8");
    expect(response.headers.get("cache-control")).toBe("no-store");
    expect(await response.json()).toEqual({
      status: "ok",
      service: "distribution-service",
      mode: "read-only",
    });
  });

  test("HEAD /health returns 200 OK with empty body", async () => {
    const response = handleRequest(new Request("http://localhost:8082/health", { method: "HEAD" }));

    expect(response.status).toBe(200);
    expect(response.headers.get("cache-control")).toBe("no-store");
    expect(await response.text()).toBe("");
  });

  test.each(["POST", "PUT", "PATCH", "DELETE"])("%s requests are rejected with 405 Method Not Allowed", async (method) => {
    const response = handleRequest(new Request("http://localhost:8082/health", { method }));

    expect(response.status).toBe(405);
    expect(response.headers.get("allow")).toBe("GET, HEAD");
    expect(response.headers.get("cache-control")).toBe("no-store");
    expect(await response.json()).toEqual({
      error: "method_not_allowed",
      message: "Distribution Service is read-only",
    });
  });

  test("GET and HEAD on unknown path return 404 Not Found", async () => {
    const getResponse = handleRequest(new Request("http://localhost:8082/unknown", { method: "GET" }));
    expect(getResponse.status).toBe(404);
    expect(await getResponse.json()).toEqual({ error: "not_found" });

    const headResponse = handleRequest(new Request("http://localhost:8082/unknown", { method: "HEAD" }));
    expect(headResponse.status).toBe(404);
    expect(await headResponse.text()).toBe("");
  });
});

describe("loadConfig", () => {
  test("uses defaults when environment variables are unset", () => {
    expect(loadConfig({})).toEqual({ host: DEFAULT_HOST, port: DEFAULT_PORT });
  });

  test("parses valid HOST and PORT", () => {
    expect(loadConfig({ HOST: "127.0.0.1", PORT: "9000" })).toEqual({ host: "127.0.0.1", port: 9000 });
  });

  test("rejects empty HOST", () => {
    expect(() => loadConfig({ HOST: "" })).toThrow();
    expect(() => loadConfig({ HOST: "   " })).toThrow();
  });

  test.each(["abc", "8082.5", "0", "65536", "-1", ""])("rejects invalid PORT '%s'", (port) => {
    expect(() => loadConfig({ PORT: port })).toThrow();
  });
});

describe("startServer", () => {
  test("serves /health and rejects POST on an ephemeral port", async () => {
    const server = startServer({ host: "127.0.0.1", port: 0 });
    try {
      const baseUrl = `http://127.0.0.1:${server.port}`;

      const health = await fetch(`${baseUrl}/health`);
      expect(health.status).toBe(200);
      expect(health.headers.get("cache-control")).toBe("no-store");
      expect(await health.json()).toEqual({
        status: "ok",
        service: "distribution-service",
        mode: "read-only",
      });

      const writeAttempt = await fetch(`${baseUrl}/health`, { method: "POST" });
      expect(writeAttempt.status).toBe(405);
      expect(writeAttempt.headers.get("allow")).toBe("GET, HEAD");
    } finally {
      await server.stop(true);
    }
  });
});
