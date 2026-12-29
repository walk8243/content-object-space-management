import { describe, expect, test } from "bun:test";
import { handleRequest, startServer, type AppDependencies } from "./app";
import {
  DEFAULT_CORS_ALLOWED_ORIGINS,
  DEFAULT_HOST,
  DEFAULT_PORT,
  DEFAULT_STORAGE_BASE_URL,
  DEFAULT_VERIFIED_BUCKET,
  loadConfig,
  normalizeBaseUrl,
} from "./config";
import type { MediaMetadataRepository, ResolvedMediaRecord } from "./repository";
import { GcsHttpStorageReader, type VerifiedStorageReader } from "./storage";

const SPACE_ID = "00000000-0000-0000-0000-000000000001";
const OBJECT_ID = "11111111-1111-1111-1111-111111111111";
const JOB_ID = "22222222-2222-2222-2222-222222222222";
const VALID_KEY = `${SPACE_ID}/${OBJECT_ID}/thumbnail_png/${JOB_ID}/thumbnail.png`;

function makeDeps(
  record: ResolvedMediaRecord | null,
  bytes: Uint8Array = new Uint8Array([137, 80, 78, 71]),
  options?: {
    repoThrows?: boolean;
    storageKind?: "ok" | "not_found" | "error";
    onRepoCall?: () => void;
    onError?: (event: string, error: unknown) => void;
  },
): AppDependencies {
  const repository: MediaMetadataRepository = {
    async findReadyObjectType() {
      options?.onRepoCall?.();
      if (options?.repoThrows) {
        throw new Error("db down");
      }
      return record;
    },
    async close() {},
  };

  const storage: VerifiedStorageReader = {
    async openObject(_objectKey, method) {
      if (options?.storageKind === "not_found") {
        return { kind: "not_found" };
      }
      if (options?.storageKind === "error") {
        return { kind: "error", message: "upstream 503" };
      }
      return {
        kind: "ok",
        body:
          method === "HEAD"
            ? null
            : new ReadableStream({
                start(controller) {
                  controller.enqueue(bytes);
                  controller.close();
                },
              }),
        contentType: "image/png",
        contentLength: String(bytes.byteLength),
      };
    },
  };

  return {
    repository,
    storage,
    verifiedBucket: "cosm-verified-local",
    corsAllowedOrigins: ["http://localhost:3000"],
    onError: options?.onError,
  };
}

describe("handleRequest", () => {
  test("GET /health returns 200 OK with read-only status JSON and no-store header", async () => {
    const response = await handleRequest(new Request("http://localhost:8082/health", { method: "GET" }));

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
    const response = await handleRequest(new Request("http://localhost:8082/health", { method: "HEAD" }));

    expect(response.status).toBe(200);
    expect(response.headers.get("cache-control")).toBe("no-store");
    expect(await response.text()).toBe("");
  });

  test.each(["POST", "PUT", "PATCH", "DELETE"])("%s requests are rejected with 405 Method Not Allowed", async (method) => {
    const healthResp = await handleRequest(new Request("http://localhost:8082/health", { method }));
    expect(healthResp.status).toBe(405);
    expect(healthResp.headers.get("allow")).toBe("GET, HEAD");
    expect(await healthResp.json()).toEqual({
      error: "method_not_allowed",
      message: "Distribution Service is read-only",
    });

    const mediaResp = await handleRequest(
      new Request(`http://localhost:8082/api/v1/spaces/${SPACE_ID}/objects/${OBJECT_ID}/types/thumbnail_png`, {
        method,
      }),
    );
    expect(mediaResp.status).toBe(405);
    expect(mediaResp.headers.get("allow")).toBe("GET, HEAD");
  });

  test("GET and HEAD on unknown path return 404 Not Found", async () => {
    const getResponse = await handleRequest(new Request("http://localhost:8082/unknown", { method: "GET" }));
    expect(getResponse.status).toBe(404);
    expect(await getResponse.json()).toEqual({ error: "not_found" });

    const headResponse = await handleRequest(new Request("http://localhost:8082/unknown", { method: "HEAD" }));
    expect(headResponse.status).toBe(404);
    expect(await headResponse.text()).toBe("");
  });

  test("streams active and ready media on GET and returns headers only on HEAD", async () => {
    const payload = new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10]);
    const deps = makeDeps(
      {
        jobId: JOB_ID,
        storageBucket: "cosm-verified-local",
        storageObjectKey: VALID_KEY,
        filename: "thumbnail.png",
        contentType: "image/png",
        sizeBytes: payload.byteLength,
      },
      payload,
    );

    const url = `http://localhost:8082/api/v1/spaces/${SPACE_ID}/objects/${OBJECT_ID}/types/thumbnail_png`;
    const getResp = await handleRequest(
      new Request(url, { headers: { Origin: "http://localhost:3000" } }),
      deps,
    );
    expect(getResp.status).toBe(200);
    expect(getResp.headers.get("content-type")).toBe("image/png");
    expect(getResp.headers.get("content-length")).toBe(String(payload.byteLength));
    expect(getResp.headers.get("etag")).toBe(`"${JOB_ID}"`);
    expect(getResp.headers.get("x-content-type-options")).toBe("nosniff");
    expect(getResp.headers.get("cache-control")).toBe("no-cache");
    expect(getResp.headers.get("access-control-allow-origin")).toBe("http://localhost:3000");
    expect(new Uint8Array(await getResp.arrayBuffer())).toEqual(payload);

    const headResp = await handleRequest(new Request(url, { method: "HEAD" }), deps);
    expect(headResp.status).toBe(200);
    expect(headResp.headers.get("content-length")).toBe(String(payload.byteLength));
    expect(await headResp.text()).toBe("");
  });

  test("returns 404 without hitting DB for malformed UUID or typeName", async () => {
    let called = false;
    const deps = makeDeps(null, undefined, { onRepoCall: () => (called = true) });

    const badSpace = await handleRequest(
      new Request(`http://localhost:8082/api/v1/spaces/not-a-uuid/objects/${OBJECT_ID}/types/original`),
      deps,
    );
    expect(badSpace.status).toBe(404);
    expect(called).toBe(false);

    const badType = await handleRequest(
      new Request(`http://localhost:8082/api/v1/spaces/${SPACE_ID}/objects/${OBJECT_ID}/types/bad-type!`),
      deps,
    );
    expect(badType.status).toBe(404);
    expect(called).toBe(false);
  });

  test("returns 404 when media is missing, non-active, pending, or violates bucket/path rules", async () => {
    const url = `http://localhost:8082/api/v1/spaces/${SPACE_ID}/objects/${OBJECT_ID}/types/thumbnail_png`;

    expect((await handleRequest(new Request(url), makeDeps(null))).status).toBe(404);

    // Reject quarantine bucket even if somehow present in DB
    const quarantineDeps = makeDeps({
      jobId: JOB_ID,
      storageBucket: "cosm-quarantine-local",
      storageObjectKey: VALID_KEY,
      filename: "thumbnail.png",
      contentType: "image/png",
      sizeBytes: 4,
    });
    expect((await handleRequest(new Request(url), quarantineDeps)).status).toBe(404);

    // Reject path traversal, dot-only, or trailing-slash object keys
    const traversalDeps = makeDeps({
      jobId: JOB_ID,
      storageBucket: "cosm-verified-local",
      storageObjectKey: `${SPACE_ID}/${OBJECT_ID}/thumbnail_png/${JOB_ID}/../secret.png`,
      filename: "secret.png",
      contentType: "image/png",
      sizeBytes: 4,
    });
    expect((await handleRequest(new Request(url), traversalDeps)).status).toBe(404);

    const singleDotDeps = makeDeps({
      jobId: JOB_ID,
      storageBucket: "cosm-verified-local",
      storageObjectKey: `${SPACE_ID}/${OBJECT_ID}/thumbnail_png/${JOB_ID}/.`,
      filename: ".",
      contentType: "image/png",
      sizeBytes: 4,
    });
    expect((await handleRequest(new Request(url), singleDotDeps)).status).toBe(404);

    const trailingSlashDeps = makeDeps({
      jobId: JOB_ID,
      storageBucket: "cosm-verified-local",
      storageObjectKey: `${SPACE_ID}/${OBJECT_ID}/thumbnail_png/${JOB_ID}/`,
      filename: null,
      contentType: "image/png",
      sizeBytes: 4,
    });
    expect((await handleRequest(new Request(url), trailingSlashDeps)).status).toBe(404);

    // Unsafe inline MIME types (e.g. text/html or image/svg+xml) fall back to application/octet-stream
    const unsafeMimeDeps = makeDeps({
      jobId: JOB_ID,
      storageBucket: "cosm-verified-local",
      storageObjectKey: VALID_KEY,
      filename: "payload.html",
      contentType: "text/html; charset=utf-8",
      sizeBytes: 4,
    });
    const safeResp = await handleRequest(new Request(url), unsafeMimeDeps);
    expect(safeResp.status).toBe(200);
    expect(safeResp.headers.get("content-type")).toBe("application/octet-stream");
    expect(safeResp.headers.get("x-content-type-options")).toBe("nosniff");

    const missingInGcs = makeDeps(
      {
        jobId: JOB_ID,
        storageBucket: "cosm-verified-local",
        storageObjectKey: VALID_KEY,
        filename: "thumbnail.png",
        contentType: "image/png",
        sizeBytes: 4,
      },
      undefined,
      { storageKind: "not_found" },
    );
    expect((await handleRequest(new Request(url), missingInGcs)).status).toBe(404);
  });

  test("returns 502 when DB query or upstream storage fails", async () => {
    const url = `http://localhost:8082/api/v1/spaces/${SPACE_ID}/objects/${OBJECT_ID}/types/thumbnail_png`;
    const dbErr = await handleRequest(new Request(url), makeDeps(null, undefined, { repoThrows: true }));
    expect(dbErr.status).toBe(502);
    expect((await dbErr.json()).error).toBe("metadata_unavailable");

    const storageErr = await handleRequest(
      new Request(url),
      makeDeps(
        {
          jobId: JOB_ID,
          storageBucket: "cosm-verified-local",
          storageObjectKey: VALID_KEY,
          filename: "thumbnail.png",
          contentType: "image/png",
          sizeBytes: 4,
        },
        undefined,
        { storageKind: "error" },
      ),
    );
    expect(storageErr.status).toBe(502);
    expect((await storageErr.json()).error).toBe("storage_unavailable");
  });
});

describe("GcsHttpStorageReader", () => {
  test("streams GET with URL-encoded object key and alt=media, cancels body on HEAD, and classifies 404/500", async () => {
    let lastPathname = "";
    let lastAlt = "";
    const mockServer = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      fetch(req) {
        const u = new URL(req.url);
        lastPathname = u.pathname;
        lastAlt = u.searchParams.get("alt") ?? "";
        if (u.pathname.includes("missing")) {
          return new Response("not found", { status: 404 });
        }
        if (u.pathname.includes("boom")) {
          return new Response("error", { status: 500 });
        }
        return new Response("hello-media", {
          status: 200,
          headers: { "Content-Type": "image/png" },
        });
      },
    });

    try {
      const reader = new GcsHttpStorageReader(`http://127.0.0.1:${mockServer.port}`, "cosm-verified-local");

      const okGet = await reader.openObject(VALID_KEY, "GET");
      expect(okGet.kind).toBe("ok");
      expect(lastPathname).toBe(`/storage/v1/b/cosm-verified-local/o/${encodeURIComponent(VALID_KEY)}`);
      expect(lastAlt).toBe("media");
      if (okGet.kind === "ok") {
        expect(await new Response(okGet.body).text()).toBe("hello-media");
      }

      const okHead = await reader.openObject(VALID_KEY, "HEAD");
      expect(okHead.kind).toBe("ok");
      if (okHead.kind === "ok") {
        expect(okHead.body).toBeNull();
      }

      expect((await reader.openObject("missing.png", "GET")).kind).toBe("not_found");
      expect((await reader.openObject("boom.png", "GET")).kind).toBe("error");
    } finally {
      await mockServer.stop(true);
    }
  });
});

describe("loadConfig", () => {
  test("uses defaults when environment variables are unset", () => {
    const config = loadConfig({});
    expect(config.host).toBe(DEFAULT_HOST);
    expect(config.port).toBe(DEFAULT_PORT);
    expect(config.storageBaseUrl).toBe(DEFAULT_STORAGE_BASE_URL);
    expect(config.verifiedBucket).toBe(DEFAULT_VERIFIED_BUCKET);
    expect(config.databaseUrl).toBe("postgresql://cosm:cosm_local_dev@localhost:5432/cosm");
    expect(config.corsAllowedOrigins).toEqual(DEFAULT_CORS_ALLOWED_ORIGINS);
  });

  test("parses valid overrides and normalizes emulator URL", () => {
    const config = loadConfig({
      HOST: "127.0.0.1",
      PORT: "9000",
      DATABASE_URL: "postgres://reader:secret@db:5432/cosm",
      STORAGE_EMULATOR_HOST: "gcs-emulator:4443/",
      GCS_BUCKET_VERIFIED: "custom-verified",
      COSM_CORS_ALLOWED_ORIGINS: "http://localhost:3000, https://app.example.com ",
    });
    expect(config.host).toBe("127.0.0.1");
    expect(config.port).toBe(9000);
    expect(config.databaseUrl).toBe("postgres://reader:secret@db:5432/cosm");
    expect(config.storageBaseUrl).toBe("http://gcs-emulator:4443");
    expect(config.verifiedBucket).toBe("custom-verified");
    expect(config.corsAllowedOrigins).toEqual(["http://localhost:3000", "https://app.example.com"]);
    expect(normalizeBaseUrl("https://storage.googleapis.com///")).toBe("https://storage.googleapis.com");
  });

  test("rejects empty HOST, invalid PORT, and invalid DATABASE_URL", () => {
    expect(() => loadConfig({ HOST: "" })).toThrow();
    expect(() => loadConfig({ HOST: "   " })).toThrow();
    expect(() => loadConfig({ DATABASE_URL: "mysql://localhost/db" })).toThrow();
    expect(() => loadConfig({ GCS_BUCKET_VERIFIED: "   " })).toThrow();
  });

  test.each(["abc", "8082.5", "0", "65536", "-1", ""])("rejects invalid PORT '%s'", (port) => {
    expect(() => loadConfig({ PORT: port })).toThrow();
  });
});

describe("startServer", () => {
  test("serves /health and rejects POST on an ephemeral port", async () => {
    const { server } = startServer({ host: "127.0.0.1", port: 0 });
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
