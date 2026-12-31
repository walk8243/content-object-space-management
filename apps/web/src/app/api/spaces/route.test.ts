import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SPACE_ID, type WebServerConfig } from "../../../lib/config.ts";
import { handleCreateSpace, handleListSpaces } from "./route.ts";

const CUSTOM_DEFAULT_SPACE_ID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
const TEST_CONFIG: WebServerConfig = {
  ingestionApiUrl: "http://ingestion.internal:8080",
  distributionServiceUrl: "http://distribution.internal:8082",
  defaultSpaceId: CUSTOM_DEFAULT_SPACE_ID,
};

const SAMPLE_SPACES = [
  {
    id: DEFAULT_SPACE_ID,
    slug: "default",
    name: "Default Space",
    maxStorageBytes: null,
    createdAt: "2026-12-29T10:00:00Z",
    updatedAt: "2026-12-29T10:00:00Z",
  },
  {
    id: CUSTOM_DEFAULT_SPACE_ID,
    slug: "studio",
    name: "Studio Space",
    maxStorageBytes: 5_368_709_120,
    createdAt: "2026-12-29T11:00:00Z",
    updatedAt: "2026-12-29T11:00:00Z",
  },
];

test("handleListSpaces proxies GET to Ingestion API and returns runtime defaultSpaceId with spaces", async () => {
  let requestedUrl = "";
  let requestedMethod = "";
  let requestedCache: RequestCache | undefined;

  const response = await handleListSpaces(new Request("http://localhost:3000/api/spaces"), {
    config: TEST_CONFIG,
    fetchImpl: async (input, init) => {
      requestedUrl = String(input);
      requestedMethod = init?.method ?? "GET";
      requestedCache = init?.cache;
      return Response.json(SAMPLE_SPACES, { status: 200 });
    },
  });

  assert.equal(requestedUrl, "http://ingestion.internal:8080/api/v1/spaces");
  assert.equal(requestedMethod, "GET");
  assert.equal(requestedCache, "no-store");
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  assert.deepEqual(await response.json(), {
    defaultSpaceId: CUSTOM_DEFAULT_SPACE_ID,
    spaces: SAMPLE_SPACES,
  });
});

test("handleListSpaces returns 502 server_configuration_error when COSM_DEFAULT_SPACE_ID is invalid", async () => {
  const previous = process.env.COSM_DEFAULT_SPACE_ID;
  process.env.COSM_DEFAULT_SPACE_ID = "not-a-valid-uuid";

  try {
    const response = await handleListSpaces(new Request("http://localhost:3000/api/spaces"));
    assert.equal(response.status, 502);
    assert.equal(response.headers.get("cache-control"), "no-store");
    assert.equal(response.headers.get("x-content-type-options"), "nosniff");
    const body = (await response.json()) as { error: string; message: string };
    assert.equal(body.error, "server_configuration_error");
    assert.match(body.message, /COSM_DEFAULT_SPACE_ID/);
  } finally {
    if (previous === undefined) {
      delete process.env.COSM_DEFAULT_SPACE_ID;
    } else {
      process.env.COSM_DEFAULT_SPACE_ID = previous;
    }
  }
});

test("handleListSpaces returns 502 upstream_unavailable when Ingestion API is unreachable", async () => {
  const response = await handleListSpaces(new Request("http://localhost:3000/api/spaces"), {
    config: TEST_CONFIG,
    fetchImpl: async () => {
      throw new TypeError("connection refused");
    },
  });

  assert.equal(response.status, 502);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  const body = (await response.json()) as { error: string; message: string };
  assert.equal(body.error, "upstream_unavailable");
  assert.match(body.message, /connection refused/);
});

test("handleListSpaces returns 502 upstream_unavailable when upstream body stream fails mid-read", async () => {
  const failingStream = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.error(new Error("socket hang up"));
    },
  });

  const response = await handleListSpaces(new Request("http://localhost:3000/api/spaces"), {
    config: TEST_CONFIG,
    fetchImpl: async () =>
      new Response(failingStream, {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
  });

  assert.equal(response.status, 502);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  const body = (await response.json()) as { error: string; message: string };
  assert.equal(body.error, "upstream_unavailable");
  assert.match(body.message, /socket hang up/);
});

test("handleListSpaces preserves non-2xx error status and normalizes non-JSON upstream Content-Type, while rejecting unexpected 3xx", async () => {
  const response = await handleListSpaces(new Request("http://localhost:3000/api/spaces"), {
    config: TEST_CONFIG,
    fetchImpl: async () =>
      new Response("<html><body>Service Unavailable</body></html>", {
        status: 503,
        headers: { "Content-Type": "text/html; charset=utf-8" },
      }),
  });

  assert.equal(response.status, 503);
  assert.equal(response.headers.get("content-type"), "application/json; charset=utf-8");
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");

  const unexpected304 = await handleListSpaces(new Request("http://localhost:3000/api/spaces"), {
    config: TEST_CONFIG,
    fetchImpl: async () => new Response(null, { status: 304 }),
  });

  assert.equal(unexpected304.status, 502);
  assert.equal(unexpected304.headers.get("cache-control"), "no-store");
  assert.equal(unexpected304.headers.get("x-content-type-options"), "nosniff");
  const body304 = (await unexpected304.json()) as { error: string };
  assert.equal(body304.error, "invalid_upstream_response");
});

test("handleListSpaces returns 502 invalid_upstream_response on invalid JSON, non-array, or invalid Space schema", async () => {
  const cases = [
    "not-json",
    JSON.stringify({ items: SAMPLE_SPACES }),
    JSON.stringify([{ ...SAMPLE_SPACES[0], id: "invalid-uuid" }]),
  ];

  for (const rawBody of cases) {
    const response = await handleListSpaces(new Request("http://localhost:3000/api/spaces"), {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        new Response(rawBody, {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
    });

    assert.equal(response.status, 502);
    assert.equal(response.headers.get("cache-control"), "no-store");
    assert.equal(response.headers.get("x-content-type-options"), "nosniff");
    const body = (await response.json()) as { error: string };
    assert.equal(body.error, "invalid_upstream_response");
  }
});

test("handleCreateSpace proxies valid POST to Ingestion API and returns 201 with security headers", async () => {
  let requestedUrl = "";
  let requestedMethod = "";
  let requestedBody = "";

  const request = new Request("http://localhost:3000/api/spaces", {
    method: "POST",
    headers: { "Content-Type": "application/json; charset=utf-8" },
    body: JSON.stringify({ slug: "  studio  ", name: "  Studio Space  ", maxStorageBytes: 5_368_709_120 }),
  });

  const response = await handleCreateSpace(request, {
    config: TEST_CONFIG,
    fetchImpl: async (input, init) => {
      requestedUrl = String(input);
      requestedMethod = init?.method ?? "";
      requestedBody = String(init?.body ?? "");
      return Response.json(SAMPLE_SPACES[1], { status: 201 });
    },
  });

  assert.equal(requestedUrl, "http://ingestion.internal:8080/api/v1/spaces");
  assert.equal(requestedMethod, "POST");
  assert.deepEqual(JSON.parse(requestedBody), {
    slug: "studio",
    name: "Studio Space",
    maxStorageBytes: 5_368_709_120,
  });
  assert.equal(response.status, 201);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  assert.deepEqual(await response.json(), SAMPLE_SPACES[1]);
});

test("handleCreateSpace rejects non-JSON Content-Type, oversized bodies (including chunked streams), and invalid payloads without calling upstream", async () => {
  let called = false;
  const fetchImpl: typeof fetch = async () => {
    called = true;
    return Response.json(SAMPLE_SPACES[0], { status: 201 });
  };

  for (const invalidContentType of [undefined, "text/plain", "application/x-www-form-urlencoded"]) {
    const headers = new Headers();
    if (invalidContentType) {
      headers.set("Content-Type", invalidContentType);
    }
    const unsupported = await handleCreateSpace(
      new Request("http://localhost:3000/api/spaces", {
        method: "POST",
        headers,
        body: JSON.stringify({ slug: "ok", name: "Ok" }),
      }),
      { config: TEST_CONFIG, fetchImpl },
    );
    assert.equal(unsupported.status, 415);
    assert.equal(unsupported.headers.get("cache-control"), "no-store");
    assert.equal(unsupported.headers.get("x-content-type-options"), "nosniff");
    assert.equal(((await unsupported.json()) as { error: string }).error, "unsupported_media_type");
    assert.equal(called, false);
  }

  const oversized = await handleCreateSpace(
    new Request("http://localhost:3000/api/spaces", {
      method: "POST",
      headers: { "Content-Type": "application/json", "Content-Length": "70000" },
      body: JSON.stringify({ slug: "ok", name: "Ok" }),
    }),
    { config: TEST_CONFIG, fetchImpl },
  );
  assert.equal(oversized.status, 413);
  assert.equal(called, false);

  let streamCancelled = false;
  const oversizedStream = new ReadableStream<Uint8Array>({
    pull(controller) {
      controller.enqueue(new Uint8Array(40_000));
    },
    cancel() {
      streamCancelled = true;
    },
  });
  const oversizedChunked = await handleCreateSpace(
    new Request("http://localhost:3000/api/spaces", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: oversizedStream,
      // @ts-expect-error Node.js fetch requires duplex: "half" for ReadableStream request bodies
      duplex: "half",
    }),
    { config: TEST_CONFIG, fetchImpl },
  );
  assert.equal(oversizedChunked.status, 413);
  assert.equal(oversizedChunked.headers.get("cache-control"), "no-store");
  assert.equal(oversizedChunked.headers.get("x-content-type-options"), "nosniff");
  assert.equal(streamCancelled, true);
  assert.equal(called, false);

  for (const rawBody of [
    "{invalid-json",
    JSON.stringify({ slug: "Bad_Slug", name: "Ok" }),
    JSON.stringify({ slug: "ok", name: "   " }),
    JSON.stringify({ slug: "ok", name: "Ok", maxStorageBytes: 12.5 }),
  ]) {
    const response = await handleCreateSpace(
      new Request("http://localhost:3000/api/spaces", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: rawBody,
      }),
      { config: TEST_CONFIG, fetchImpl },
    );
    assert.equal(response.status, 400);
    assert.equal(response.headers.get("cache-control"), "no-store");
    assert.equal(response.headers.get("x-content-type-options"), "nosniff");
    assert.equal(called, false);
  }
});

test("handleCreateSpace forwards upstream 409 conflict and handles 502 errors safely", async () => {
  const conflictRes = await handleCreateSpace(
    new Request("http://localhost:3000/api/spaces", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ slug: "studio", name: "Studio", maxStorageBytes: null }),
    }),
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        Response.json(
          { error: "conflict", message: "Space slug already exists: studio" },
          { status: 409 },
        ),
    },
  );
  assert.equal(conflictRes.status, 409);
  assert.equal(conflictRes.headers.get("cache-control"), "no-store");
  assert.equal(conflictRes.headers.get("x-content-type-options"), "nosniff");
  const conflictBody = (await conflictRes.json()) as { error: string };
  assert.equal(conflictBody.error, "conflict");

  const unavailableRes = await handleCreateSpace(
    new Request("http://localhost:3000/api/spaces", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ slug: "studio", name: "Studio" }),
    }),
    {
      config: TEST_CONFIG,
      fetchImpl: async () => {
        throw new TypeError("ECONNREFUSED");
      },
    },
  );
  assert.equal(unavailableRes.status, 502);
  assert.equal(((await unavailableRes.json()) as { error: string }).error, "upstream_unavailable");

  const failingStream = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.error(new Error("socket closed"));
    },
  });
  const streamErrRes = await handleCreateSpace(
    new Request("http://localhost:3000/api/spaces", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ slug: "studio", name: "Studio" }),
    }),
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        new Response(failingStream, {
          status: 201,
          headers: { "Content-Type": "application/json" },
        }),
    },
  );
  assert.equal(streamErrRes.status, 502);
  assert.equal(((await streamErrRes.json()) as { error: string }).error, "upstream_unavailable");

  const unexpected302 = await handleCreateSpace(
    new Request("http://localhost:3000/api/spaces", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ slug: "studio", name: "Studio" }),
    }),
    {
      config: TEST_CONFIG,
      fetchImpl: async () => new Response(null, { status: 302 }),
    },
  );
  assert.equal(unexpected302.status, 502);
  assert.equal(((await unexpected302.json()) as { error: string }).error, "invalid_upstream_response");

  const badSchema = await handleCreateSpace(
    new Request("http://localhost:3000/api/spaces", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ slug: "studio", name: "Studio" }),
    }),
    {
      config: TEST_CONFIG,
      fetchImpl: async () => Response.json({ ...SAMPLE_SPACES[1], maxStorageBytes: -1 }, { status: 201 }),
    },
  );
  assert.equal(badSchema.status, 502);
  assert.equal(((await badSchema.json()) as { error: string }).error, "invalid_upstream_response");

  const previous = process.env.COSM_DEFAULT_SPACE_ID;
  process.env.COSM_DEFAULT_SPACE_ID = "invalid-uuid";
  try {
    const configErrRes = await handleCreateSpace(
      new Request("http://localhost:3000/api/spaces", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ slug: "studio", name: "Studio" }),
      }),
    );
    assert.equal(configErrRes.status, 502);
    assert.equal(((await configErrRes.json()) as { error: string }).error, "server_configuration_error");
  } finally {
    if (previous === undefined) {
      delete process.env.COSM_DEFAULT_SPACE_ID;
    } else {
      process.env.COSM_DEFAULT_SPACE_ID = previous;
    }
  }
});
