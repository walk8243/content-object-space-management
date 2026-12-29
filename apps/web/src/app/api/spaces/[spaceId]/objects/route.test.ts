import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SPACE_ID, type WebServerConfig } from "../../../../../lib/config.ts";
import { MAX_UPLOAD_SIZE_BYTES } from "../../../../../lib/cosm-types.ts";
import { handleListObjects, handleUploadObject } from "./route.ts";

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

test("handleUploadObject rejects missing file with 400", async () => {
  const formData = new FormData();
  const response = await handleUploadObject(
    new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects`, {
      method: "POST",
      body: formData,
    }),
    DEFAULT_SPACE_ID,
    { config: TEST_CONFIG },
  );

  assert.equal(response.status, 400);
});

test("handleUploadObject rejects oversized file with 413 without calling upstream", async () => {
  let called = false;
  const formData = new FormData();
  formData.append(
    "file",
    new File([new Uint8Array(MAX_UPLOAD_SIZE_BYTES + 1)], "huge.png", { type: "image/png" }),
  );
  const response = await handleUploadObject(
    new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects`, {
      method: "POST",
      body: formData,
    }),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () => {
        called = true;
        return new Response("{}", { status: 201 });
      },
    },
  );

  assert.equal(response.status, 413);
  assert.equal(called, false);
});

test("handleUploadObject forwards valid multipart file to Ingestion API and preserves upstream status", async () => {
  let requestedUrl = "";
  let forwardedFilename = "";
  let forwardedSize = 0;

  const formData = new FormData();
  formData.append("file", new File([new Uint8Array([0x89, 0x50, 0x4e, 0x47])], "cat.png", { type: "image/png" }));

  const response = await handleUploadObject(
    new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects`, {
      method: "POST",
      body: formData,
    }),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async (input, init) => {
        requestedUrl = String(input);
        const body = init?.body;
        assert.ok(body instanceof FormData);
        const file = body.get("file");
        assert.ok(file instanceof File);
        forwardedFilename = file.name;
        forwardedSize = file.size;
        return Response.json({ id: "created-1", name: "cat.png" }, { status: 201 });
      },
    },
  );

  assert.equal(requestedUrl, `http://ingestion.internal:8080/api/v1/spaces/${DEFAULT_SPACE_ID}/objects`);
  assert.equal(forwardedFilename, "cat.png");
  assert.equal(forwardedSize, 4);
  assert.equal(response.status, 201);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.deepEqual(await response.json(), { id: "created-1", name: "cat.png" });
});

test("handleUploadObject passes through 415 response from Ingestion API", async () => {
  const formData = new FormData();
  formData.append("file", new File([new Uint8Array([1, 2, 3])], "fake.png", { type: "image/png" }));

  const response = await handleUploadObject(
    new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects`, {
      method: "POST",
      body: formData,
    }),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        Response.json(
          { error: "unsupported_media_type", message: "Unsupported image format" },
          { status: 415 },
        ),
    },
  );

  assert.equal(response.status, 415);
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  const body = (await response.json()) as { error: string };
  assert.equal(body.error, "unsupported_media_type");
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
