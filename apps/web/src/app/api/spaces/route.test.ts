import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SPACE_ID, type WebServerConfig } from "../../../lib/config.ts";
import { handleListSpaces } from "./route.ts";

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
    createdAt: "2026-12-29T10:00:00Z",
    updatedAt: "2026-12-29T10:00:00Z",
  },
  {
    id: CUSTOM_DEFAULT_SPACE_ID,
    slug: "studio",
    name: "Studio Space",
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

test("handleListSpaces preserves non-2xx status and normalizes non-JSON upstream Content-Type", async () => {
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
