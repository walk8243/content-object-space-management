import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SPACE_ID, type WebServerConfig } from "../../../../../lib/config.ts";
import { handleListObjects } from "./route.ts";

const TEST_CONFIG: WebServerConfig = {
  ingestionApiUrl: "http://ingestion.internal:8080",
  distributionServiceUrl: "http://distribution.internal:8082",
  defaultSpaceId: DEFAULT_SPACE_ID,
};

test("handleListObjects rejects invalid spaceId UUID with 400", async () => {
  let called = false;
  const response = await handleListObjects(
    new Request("http://localhost:3000/api/spaces/bad/objects"),
    "bad",
    {
      config: TEST_CONFIG,
      fetchImpl: async () => {
        called = true;
        return new Response("[]", { status: 200 });
      },
    },
  );

  assert.equal(response.status, 400);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal(called, false);
});

test("handleListObjects proxies GET to Ingestion API with no-store", async () => {
  let requestedUrl = "";
  let requestedMethod = "";
  const response = await handleListObjects(
    new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects`),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async (input, init) => {
        requestedUrl = String(input);
        requestedMethod = init?.method ?? "GET";
        return Response.json([{ id: "obj-1" }], { status: 200 });
      },
    },
  );

  assert.equal(requestedUrl, `http://ingestion.internal:8080/api/v1/spaces/${DEFAULT_SPACE_ID}/objects`);
  assert.equal(requestedMethod, "GET");
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.deepEqual(await response.json(), [{ id: "obj-1" }]);
});

test("handleListObjects returns 502 when Ingestion API is unreachable", async () => {
  const response = await handleListObjects(
    new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects`),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () => {
        throw new TypeError("connection refused");
      },
    },
  );

  assert.equal(response.status, 502);
  const body = (await response.json()) as { error: string; message: string };
  assert.equal(body.error, "upstream_unavailable");
  assert.match(body.message, /connection refused/);
});

test("handleListObjects normalizes unexpected non-JSON upstream Content-Type to prevent HTML reflection", async () => {
  const response = await handleListObjects(
    new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects`),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        new Response("<html><body>Bad Gateway</body></html>", {
          status: 502,
          headers: { "Content-Type": "text/html; charset=utf-8" },
        }),
    },
  );

  assert.equal(response.status, 502);
  assert.equal(response.headers.get("content-type"), "application/json; charset=utf-8");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
});
