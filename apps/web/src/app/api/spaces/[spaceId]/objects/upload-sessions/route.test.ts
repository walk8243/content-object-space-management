import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SPACE_ID, type WebServerConfig } from "../../../../../../lib/config.ts";
import { MAX_UPLOAD_SIZE_BYTES } from "../../../../../../lib/cosm-types.ts";
import { handleCreateUploadSession } from "./route.ts";

const TEST_CONFIG: WebServerConfig = {
  ingestionApiUrl: "http://ingestion.internal:8080",
  distributionServiceUrl: "http://distribution.internal:8082",
  defaultSpaceId: DEFAULT_SPACE_ID,
};

const VALID_SESSION_RESPONSE = {
  objectId: "11111111-1111-1111-1111-111111111111",
  originalJobId: "22222222-2222-2222-2222-222222222222",
  thumbnailJobId: "33333333-3333-3333-3333-333333333333",
  status: "quarantined",
  objectKey: `${DEFAULT_SPACE_ID}/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png`,
  upload: {
    method: "PUT",
    url: "http://localhost:4443/cosm-quarantine-local/key?X-Goog-Algorithm=GOOG4-RSA-SHA256",
    expiresAt: "2026-12-30T11:00:00Z",
    requiredHeaders: {
      "Content-Type": "image/png",
      "X-Goog-Content-Length-Range": "124560,124560",
      "X-Goog-Meta-Cosm-Object-Id": "11111111-1111-1111-1111-111111111111",
      "X-Goog-Meta-Cosm-Job-Id": "22222222-2222-2222-2222-222222222222",
    },
  },
};

function jsonPost(body: string, contentType = "application/json"): Request {
  return new Request(`http://localhost:3000/api/spaces/${DEFAULT_SPACE_ID}/objects/upload-sessions`, {
    method: "POST",
    headers: { "Content-Type": contentType },
    body,
  });
}

test("handleCreateUploadSession proxies valid JSON payload and returns 201 session", async () => {
  let requestedUrl = "";
  let requestedMethod = "";
  let requestedBody = "";

  const response = await handleCreateUploadSession(
    jsonPost(JSON.stringify({ filename: "photo.png", contentType: "image/png", sizeBytes: 124560 })),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async (input, init) => {
        requestedUrl = String(input);
        requestedMethod = init?.method ?? "";
        requestedBody = String(init?.body ?? "");
        return Response.json(VALID_SESSION_RESPONSE, { status: 201 });
      },
    },
  );

  assert.equal(
    requestedUrl,
    `http://ingestion.internal:8080/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/upload-sessions`,
  );
  assert.equal(requestedMethod, "POST");
  assert.deepEqual(JSON.parse(requestedBody), {
    filename: "photo.png",
    contentType: "image/png",
    sizeBytes: 124560,
  });
  assert.equal(response.status, 201);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  assert.deepEqual(await response.json(), VALID_SESSION_RESPONSE);
});

test("handleCreateUploadSession rejects invalid spaceId, non-JSON contentType, malformed JSON, and bad sizeBytes", async () => {
  let called = false;
  const fetchImpl: typeof fetch = async () => {
    called = true;
    return Response.json(VALID_SESSION_RESPONSE, { status: 201 });
  };

  assert.equal(
    (await handleCreateUploadSession(jsonPost("{}"), "bad-uuid", { config: TEST_CONFIG, fetchImpl })).status,
    400,
  );
  assert.equal(
    (
      await handleCreateUploadSession(jsonPost("file=abc", "multipart/form-data"), DEFAULT_SPACE_ID, {
        config: TEST_CONFIG,
        fetchImpl,
      })
    ).status,
    415,
  );
  assert.equal(
    (await handleCreateUploadSession(jsonPost("{bad json"), DEFAULT_SPACE_ID, { config: TEST_CONFIG, fetchImpl })).status,
    400,
  );
  assert.equal(
    (
      await handleCreateUploadSession(
        jsonPost(JSON.stringify({ filename: "a.png", contentType: "image/png", sizeBytes: 0 })),
        DEFAULT_SPACE_ID,
        { config: TEST_CONFIG, fetchImpl },
      )
    ).status,
    400,
  );
  assert.equal(
    (
      await handleCreateUploadSession(
        jsonPost(JSON.stringify({ filename: "big.png", contentType: "image/png", sizeBytes: MAX_UPLOAD_SIZE_BYTES + 1 })),
        DEFAULT_SPACE_ID,
        { config: TEST_CONFIG, fetchImpl },
      )
    ).status,
    413,
  );
  assert.equal(
    (
      await handleCreateUploadSession(jsonPost("x".repeat(16_385)), DEFAULT_SPACE_ID, {
        config: TEST_CONFIG,
        fetchImpl,
      })
    ).status,
    413,
  );
  assert.equal(called, false);
});

test("handleCreateUploadSession forwards upstream 404/415 and guards against malformed or HTML responses", async () => {
  const res415 = await handleCreateUploadSession(
    jsonPost(JSON.stringify({ filename: "evil.html", contentType: "text/html", sizeBytes: 10 })),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        Response.json({ error: "unsupported_media_type", message: "Unsupported" }, { status: 415 }),
    },
  );
  assert.equal(res415.status, 415);
  assert.equal(res415.headers.get("x-content-type-options"), "nosniff");

  const res404 = await handleCreateUploadSession(
    jsonPost(JSON.stringify({ filename: "a.png", contentType: "image/png", sizeBytes: 10 })),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        Response.json({ error: "not_found", message: "Space not found" }, { status: 404 }),
    },
  );
  assert.equal(res404.status, 404);

  const resHtml = await handleCreateUploadSession(
    jsonPost(JSON.stringify({ filename: "a.png", contentType: "image/png", sizeBytes: 10 })),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () =>
        new Response("<html>Bad Gateway</html>", {
          status: 502,
          headers: { "Content-Type": "text/html; charset=utf-8" },
        }),
    },
  );
  assert.equal(resHtml.status, 502);
  assert.equal(resHtml.headers.get("content-type"), "application/json; charset=utf-8");

  const resInvalid201 = await handleCreateUploadSession(
    jsonPost(JSON.stringify({ filename: "a.png", contentType: "image/png", sizeBytes: 10 })),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () => Response.json({ objectId: "not-a-uuid" }, { status: 201 }),
    },
  );
  assert.equal(resInvalid201.status, 502);

  const resDown = await handleCreateUploadSession(
    jsonPost(JSON.stringify({ filename: "a.png", contentType: "image/png", sizeBytes: 10 })),
    DEFAULT_SPACE_ID,
    {
      config: TEST_CONFIG,
      fetchImpl: async () => {
        throw new TypeError("connection refused");
      },
    },
  );
  assert.equal(resDown.status, 502);
  const body = (await resDown.json()) as { error: string; message: string };
  assert.equal(body.error, "upstream_unavailable");
  assert.match(body.message, /connection refused/);
});
