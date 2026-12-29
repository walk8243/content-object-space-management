import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SPACE_ID, type WebServerConfig } from "../../../../../../lib/config.ts";
import { handleProxyMedia } from "./route.ts";

const OBJECT_ID = "11111111-1111-1111-1111-111111111111";
const TEST_CONFIG: WebServerConfig = {
  ingestionApiUrl: "http://ingestion.internal:8080",
  distributionServiceUrl: "http://distribution.internal:8082",
  defaultSpaceId: DEFAULT_SPACE_ID,
};

test("handleProxyMedia rejects invalid IDs and typeName with 404 without calling upstream", async () => {
  let called = false;
  const response = await handleProxyMedia(
    new Request("http://localhost:3000/api/media/bad/bad/.."),
    { spaceId: "bad", objectId: OBJECT_ID, typeName: "thumbnail_png" },
    {
      config: TEST_CONFIG,
      fetchImpl: async () => {
        called = true;
        return new Response("nope", { status: 200 });
      },
    },
  );

  assert.equal(response.status, 404);
  assert.equal(called, false);

  const badType = await handleProxyMedia(
    new Request(`http://localhost:3000/api/media/${DEFAULT_SPACE_ID}/${OBJECT_ID}/BAD`),
    { spaceId: DEFAULT_SPACE_ID, objectId: OBJECT_ID, typeName: "BAD" },
    { config: TEST_CONFIG },
  );
  assert.equal(badType.status, 404);
});

test("handleProxyMedia streams GET response and forwards headers from Distribution Service only", async () => {
  let requestedUrl = "";
  let requestedIfNoneMatch = "";
  const bytes = new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10]);

  const response = await handleProxyMedia(
    new Request(`http://localhost:3000/api/media/${DEFAULT_SPACE_ID}/${OBJECT_ID}/thumbnail_png`, {
      method: "GET",
      headers: { "if-none-match": '"etag-prev"' },
    }),
    { spaceId: DEFAULT_SPACE_ID, objectId: OBJECT_ID, typeName: "thumbnail_png" },
    {
      config: TEST_CONFIG,
      fetchImpl: async (input, init) => {
        requestedUrl = String(input);
        const headers = new Headers(init?.headers);
        requestedIfNoneMatch = headers.get("if-none-match") ?? "";
        return new Response(bytes, {
          status: 200,
          headers: {
            "Content-Type": "image/png",
            "Content-Length": String(bytes.byteLength),
            "Content-Disposition": 'inline; filename="thumbnail.png"',
            ETag: '"job-123"',
            "Cache-Control": "no-cache",
            "X-Content-Type-Options": "nosniff",
          },
        });
      },
    },
  );

  assert.equal(
    requestedUrl,
    `http://distribution.internal:8082/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${OBJECT_ID}/types/thumbnail_png`,
  );
  assert.equal(requestedIfNoneMatch, '"etag-prev"');
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("content-type"), "image/png");
  assert.equal(response.headers.get("content-length"), "8");
  assert.equal(response.headers.get("content-disposition"), 'inline; filename="thumbnail.png"');
  assert.equal(response.headers.get("etag"), '"job-123"');
  assert.equal(response.headers.get("cache-control"), "no-cache");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  assert.deepEqual(new Uint8Array(await response.arrayBuffer()), bytes);
});

test("handleProxyMedia omits body for HEAD requests", async () => {
  let requestedMethod = "";
  const response = await handleProxyMedia(
    new Request(`http://localhost:3000/api/media/${DEFAULT_SPACE_ID}/${OBJECT_ID}/original`, {
      method: "HEAD",
    }),
    { spaceId: DEFAULT_SPACE_ID, objectId: OBJECT_ID, typeName: "original" },
    {
      config: TEST_CONFIG,
      fetchImpl: async (_input, init) => {
        requestedMethod = init?.method ?? "";
        return new Response(null, {
          status: 200,
          headers: {
            "Content-Type": "image/png",
            "Content-Length": "1234",
          },
        });
      },
    },
  );

  assert.equal(requestedMethod, "HEAD");
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("content-length"), "1234");
  assert.equal(await response.text(), "");
});

test("handleProxyMedia returns 502 when Distribution Service is unreachable", async () => {
  const response = await handleProxyMedia(
    new Request(`http://localhost:3000/api/media/${DEFAULT_SPACE_ID}/${OBJECT_ID}/thumbnail_png`),
    { spaceId: DEFAULT_SPACE_ID, objectId: OBJECT_ID, typeName: "thumbnail_png" },
    {
      config: TEST_CONFIG,
      fetchImpl: async () => {
        throw new TypeError("socket hang up");
      },
    },
  );

  assert.equal(response.status, 502);
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  const body = (await response.json()) as { error: string; message: string };
  assert.equal(body.error, "upstream_unavailable");
  assert.match(body.message, /socket hang up/);
});

test("handleProxyMedia handles 304 Not Modified without body and normalizes unsafe 200 Content-Type", async () => {
  const notModified = await handleProxyMedia(
    new Request(`http://localhost:3000/api/media/${DEFAULT_SPACE_ID}/${OBJECT_ID}/thumbnail_png`, {
      headers: { "if-none-match": '"job-123"' },
    }),
    { spaceId: DEFAULT_SPACE_ID, objectId: OBJECT_ID, typeName: "thumbnail_png" },
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        new Response(null, {
          status: 304,
          headers: { ETag: '"job-123"' },
        }),
    },
  );
  assert.equal(notModified.status, 304);
  assert.equal(notModified.headers.get("etag"), '"job-123"');
  assert.equal(await notModified.text(), "");

  const unsafeMime = await handleProxyMedia(
    new Request(`http://localhost:3000/api/media/${DEFAULT_SPACE_ID}/${OBJECT_ID}/thumbnail_png`),
    { spaceId: DEFAULT_SPACE_ID, objectId: OBJECT_ID, typeName: "thumbnail_png" },
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        new Response("<script>alert(1)</script>", {
          status: 200,
          headers: { "Content-Type": "text/html" },
        }),
    },
  );
  assert.equal(unsafeMime.status, 200);
  assert.equal(unsafeMime.headers.get("content-type"), "application/octet-stream");
  assert.equal(unsafeMime.headers.get("x-content-type-options"), "nosniff");
});
