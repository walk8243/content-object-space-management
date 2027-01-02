import assert from "node:assert/strict";
import test from "node:test";
import {
  DEFAULT_DISTRIBUTION_SERVICE_URL,
  DEFAULT_INGESTION_API_URL,
  DEFAULT_SPACE_ID,
  loadWebServerConfig,
  normalizeServiceUrl,
} from "./config.ts";
import {
  MAX_SAFE_STORAGE_QUOTA_BYTES,
  MAX_SPACE_NAME_LENGTH,
  MAX_SPACE_SLUG_LENGTH,
  MAX_UPLOAD_SIZE_BYTES,
  buildDistributionMediaPath,
  buildSpaceSelectOptions,
  findSpaceById,
  formatBytes,
  formatSpaceQuota,
  hasActiveConversions,
  isObjectInProgress,
  isSpaceRegistered,
  isValidSpaceSlug,
  isValidTypeName,
  isValidUuid,
  parseCreateUploadSessionResponse,
  parseQuotaInputToBytes,
  parseSpacesDirectoryResponse,
  parseUpstreamSpaceItem,
  parseUpstreamSpacesList,
  resolveUploadMimeType,
  suggestSpaceSlug,
  validateCreateSpacePayload,
  validateCreateUploadSessionPayload,
  validateUploadFile,
  type CosmObjectItem,
  type CosmSpaceItem,
  type ObjectStatus,
} from "./cosm-types.ts";

function sampleObject(
  statuses: readonly ("pending" | "processing" | "ready" | "failed")[],
  objectStatus: ObjectStatus = "active",
): CosmObjectItem {
  return {
    id: "11111111-1111-1111-1111-111111111111",
    spaceId: DEFAULT_SPACE_ID,
    name: "sample.png",
    originalContentType: "image/png",
    status: objectStatus,
    metadata: {},
    createdAt: "2026-12-29T10:00:00Z",
    updatedAt: "2026-12-29T10:00:00Z",
    types: statuses.map((status, index) => ({
      id: `22222222-2222-2222-2222-22222222222${index}`,
      typeName: index === 0 ? "original" : "thumbnail_png",
      jobId: `33333333-3333-3333-3333-33333333333${index}`,
      status,
      storageBucket: "cosm-verified-local",
      storageObjectKey: null,
      filename: null,
      contentType: null,
      sizeBytes: null,
      errorMessage: null,
      metadata: {},
      createdAt: "2026-12-29T10:00:00Z",
      updatedAt: "2026-12-29T10:00:00Z",
    })),
  };
}

test("normalizeServiceUrl falls back on empty input and strips trailing slashes", () => {
  assert.equal(normalizeServiceUrl(undefined, DEFAULT_INGESTION_API_URL, "INGESTION_API_URL"), "http://localhost:8080");
  assert.equal(normalizeServiceUrl("   ", DEFAULT_DISTRIBUTION_SERVICE_URL, "DISTRIBUTION_SERVICE_URL"), "http://localhost:8082");
  assert.equal(normalizeServiceUrl("http://ingestion-api:8080///", DEFAULT_INGESTION_API_URL, "INGESTION_API_URL"), "http://ingestion-api:8080");
});

test("normalizeServiceUrl rejects non-HTTP(S) URLs, query/hash fragments, and malformed strings", () => {
  assert.throws(() => normalizeServiceUrl("ftp://example.com", DEFAULT_INGESTION_API_URL, "INGESTION_API_URL"));
  assert.throws(() => normalizeServiceUrl("not-a-url", DEFAULT_INGESTION_API_URL, "INGESTION_API_URL"));
  assert.throws(() =>
    normalizeServiceUrl("http://ingestion:8080/?foo=1", DEFAULT_INGESTION_API_URL, "INGESTION_API_URL"),
  );
  assert.throws(() =>
    normalizeServiceUrl("http://ingestion:8080/#frag", DEFAULT_INGESTION_API_URL, "INGESTION_API_URL"),
  );
});

test("loadWebServerConfig reads runtime environment variables and validates COSM_DEFAULT_SPACE_ID", () => {
  const config = loadWebServerConfig({
    INGESTION_API_URL: "http://ingestion:8080/",
    DISTRIBUTION_SERVICE_URL: "https://dist.example.com/",
    COSM_DEFAULT_SPACE_ID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
  });

  assert.deepEqual(config, {
    ingestionApiUrl: "http://ingestion:8080",
    distributionServiceUrl: "https://dist.example.com",
    defaultSpaceId: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
  });

  assert.throws(() =>
    loadWebServerConfig({
      COSM_DEFAULT_SPACE_ID: "not-a-valid-uuid",
    }),
  );
});

test("isValidUuid and isValidTypeName validate identifiers strictly", () => {
  assert.equal(isValidUuid(DEFAULT_SPACE_ID), true);
  assert.equal(isValidUuid("not-a-uuid"), false);
  assert.equal(isValidTypeName("thumbnail_png"), true);
  assert.equal(isValidTypeName("original"), true);
  assert.equal(isValidTypeName("../secret"), false);
  assert.equal(isValidTypeName("UPPER"), false);
});

test("validateUploadFile accepts JPEG, PNG, and WebP within 10MB", () => {
  assert.equal(validateUploadFile({ name: "photo.jpg", type: "image/jpeg", size: 1024 }), null);
  assert.equal(validateUploadFile({ name: "photo.png", type: "image/png", size: MAX_UPLOAD_SIZE_BYTES }), null);
  assert.equal(validateUploadFile({ name: "photo.webp", type: "image/webp; charset=binary", size: 42 }), null);
  assert.equal(validateUploadFile({ name: "fallback.jpeg", type: "", size: 100 }), null);
});

test("validateUploadFile rejects empty, oversized, and unsupported files", () => {
  assert.match(validateUploadFile({ name: "empty.png", type: "image/png", size: 0 }) ?? "", /空/);
  assert.match(
    validateUploadFile({ name: "big.png", type: "image/png", size: MAX_UPLOAD_SIZE_BYTES + 1 }) ?? "",
    /10 MB/,
  );
  assert.match(validateUploadFile({ name: "anim.gif", type: "image/gif", size: 100 }) ?? "", /対応していない/);
  assert.match(validateUploadFile({ name: "doc.pdf", type: "", size: 100 }) ?? "", /対応していない/);
});

test("isObjectInProgress and hasActiveConversions handle quarantined, rejected, deleted, and active objects", () => {
  assert.equal(hasActiveConversions([]), false);
  assert.equal(hasActiveConversions([sampleObject(["ready", "ready"])]), false);
  assert.equal(hasActiveConversions([sampleObject(["ready", "failed"])]), false);
  assert.equal(hasActiveConversions([sampleObject(["ready", "pending"])]), true);
  assert.equal(hasActiveConversions([sampleObject(["ready", "processing"])]), true);
  assert.equal(isObjectInProgress(sampleObject(["pending", "pending"], "quarantined")), true);
  assert.equal(isObjectInProgress(sampleObject(["ready", "ready"], "quarantined")), true);
  assert.equal(isObjectInProgress(sampleObject(["pending", "pending"], "rejected")), false);
  assert.equal(isObjectInProgress(sampleObject(["failed", "failed"], "rejected")), false);
  assert.equal(isObjectInProgress(sampleObject(["pending", "pending"], "deleted")), false);
  assert.equal(hasActiveConversions([sampleObject(["pending", "pending"], "rejected")]), false);
  assert.equal(hasActiveConversions([sampleObject(["pending", "pending"], "quarantined")]), true);
});

test("resolveUploadMimeType resolves supported MIME types and falls back to filename extension", () => {
  assert.equal(resolveUploadMimeType({ name: "photo.jpg", type: "image/jpeg" }), "image/jpeg");
  assert.equal(resolveUploadMimeType({ name: "photo.png", type: "image/png; charset=binary" }), "image/png");
  assert.equal(resolveUploadMimeType({ name: "photo.webp", type: "IMAGE/WEBP" }), "image/webp");
  assert.equal(resolveUploadMimeType({ name: "fallback.JPG", type: "" }), "image/jpeg");
  assert.equal(resolveUploadMimeType({ name: "fallback.jpeg", type: " " }), "image/jpeg");
  assert.equal(resolveUploadMimeType({ name: "fallback.png", type: "" }), "image/png");
  assert.equal(resolveUploadMimeType({ name: "fallback.webp", type: "" }), "image/webp");
  assert.equal(resolveUploadMimeType({ name: "anim.gif", type: "image/gif" }), null);
  assert.equal(resolveUploadMimeType({ name: "doc.pdf", type: "" }), null);
  assert.equal(resolveUploadMimeType({ name: "renamed.png", type: "text/html" }), null);
});

test("validateCreateUploadSessionPayload validates filename, contentType, and sizeBytes", () => {
  assert.deepEqual(
    validateCreateUploadSessionPayload({
      filename: "  photo.png  ",
      contentType: "  image/png  ",
      sizeBytes: 124560,
    }),
    {
      data: {
        filename: "photo.png",
        contentType: "image/png",
        sizeBytes: 124560,
      },
      error: null,
      status: 400,
    },
  );

  // Preserve unsupported MIME so Ingestion API returns 415.
  const unsupportedMime = validateCreateUploadSessionPayload({
    filename: "evil.html",
    contentType: "text/html",
    sizeBytes: 64,
  });
  assert.equal(unsupportedMime.data?.contentType, "text/html");

  const oversized = validateCreateUploadSessionPayload({
    filename: "huge.png",
    contentType: "image/png",
    sizeBytes: MAX_UPLOAD_SIZE_BYTES + 1,
  });
  assert.equal(oversized.data, null);
  assert.equal(oversized.status, 413);

  const invalidCases: unknown[] = [
    null,
    [],
    { filename: "", contentType: "image/png", sizeBytes: 10 },
    { filename: "bad\n.png", contentType: "image/png", sizeBytes: 10 },
    { filename: "a.png", contentType: "   ", sizeBytes: 10 },
    { filename: "a.png", contentType: "image/png\r\n", sizeBytes: 10 },
    { filename: "a.png", contentType: "image/png", sizeBytes: 0 },
    { filename: "a.png", contentType: "image/png", sizeBytes: -5 },
    { filename: "a.png", contentType: "image/png", sizeBytes: 12.5 },
    { filename: "a.png", contentType: "image/png", sizeBytes: "100" },
  ];
  for (const payload of invalidCases) {
    const result = validateCreateUploadSessionPayload(payload);
    assert.equal(result.data, null, `Expected invalid for payload=${JSON.stringify(payload)}`);
    assert.equal(result.status, 400);
  }
});

test("parseCreateUploadSessionResponse validates quarantined signed PUT response contract", () => {
  const valid = {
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
      },
    },
  };
  assert.deepEqual(parseCreateUploadSessionResponse(valid), valid);
  assert.equal(parseCreateUploadSessionResponse(null), null);
  assert.equal(parseCreateUploadSessionResponse({ ...valid, status: "active" }), null);
  assert.equal(parseCreateUploadSessionResponse({ ...valid, objectId: "bad-uuid" }), null);
  assert.equal(
    parseCreateUploadSessionResponse({ ...valid, upload: { ...valid.upload, method: "POST" } }),
    null,
  );
  assert.equal(
    parseCreateUploadSessionResponse({ ...valid, upload: { ...valid.upload, url: "ftp://bad" } }),
    null,
  );
  assert.equal(
    parseCreateUploadSessionResponse({
      ...valid,
      upload: { ...valid.upload, requiredHeaders: { "X-Custom": "1" } },
    }),
    null,
  );
  assert.equal(
    parseCreateUploadSessionResponse({
      ...valid,
      upload: { ...valid.upload, requiredHeaders: { "Content-Type": 123 } },
    }),
    null,
  );
});

test("buildDistributionMediaPath encodes segments and optional cache key", () => {
  assert.equal(
    buildDistributionMediaPath(DEFAULT_SPACE_ID, "11111111-1111-1111-1111-111111111111", "thumbnail_png"),
    `/api/media/${DEFAULT_SPACE_ID}/11111111-1111-1111-1111-111111111111/thumbnail_png`,
  );
  assert.equal(
    buildDistributionMediaPath(DEFAULT_SPACE_ID, "11111111-1111-1111-1111-111111111111", "original", "job 1"),
    `/api/media/${DEFAULT_SPACE_ID}/11111111-1111-1111-1111-111111111111/original?v=job%201`,
  );
});

test("formatBytes formats byte sizes cleanly including GB and TB", () => {
  assert.equal(formatBytes(null), "-");
  assert.equal(formatBytes(512), "512 B");
  assert.equal(formatBytes(2048), "2.0 KB");
  assert.equal(formatBytes(5 * 1024 * 1024), "5.00 MB");
  assert.equal(formatBytes(5 * 1024 * 1024 * 1024), "5.00 GB");
  assert.equal(formatBytes(2 * 1024 * 1024 * 1024 * 1024), "2.00 TB");
  assert.equal(formatSpaceQuota(null), "無制限");
  assert.equal(formatSpaceQuota(undefined), "無制限");
  assert.equal(formatSpaceQuota(1024 * 1024 * 512), "512.00 MB");
});

const SAMPLE_SPACES: readonly CosmSpaceItem[] = [
  {
    id: DEFAULT_SPACE_ID,
    slug: "default",
    name: "Default Space",
    maxStorageBytes: null,
    createdAt: "2026-12-29T10:00:00Z",
    updatedAt: "2026-12-29T10:00:00Z",
  },
  {
    id: "00000000-0000-0000-0000-00000000000a",
    slug: "marketing",
    name: "Marketing Team",
    maxStorageBytes: 5 * 1024 * 1024 * 1024,
    createdAt: "2026-12-29T11:00:00Z",
    updatedAt: "2026-12-29T11:00:00Z",
  },
];

test("parseUpstreamSpaceItem and parseUpstreamSpacesList handle maxStorageBytes and reject malformed payloads", () => {
  assert.deepEqual(parseUpstreamSpacesList([]), []);
  // Missing maxStorageBytes is normalized to null for backwards compatibility.
  assert.deepEqual(
    parseUpstreamSpacesList([
      {
        id: ` ${DEFAULT_SPACE_ID} `,
        slug: " default ",
        name: " Default Space ",
        createdAt: " 2026-12-29T10:00:00Z ",
        updatedAt: " 2026-12-29T10:00:00Z ",
      },
    ]),
    [SAMPLE_SPACES[0]],
  );
  assert.deepEqual(parseUpstreamSpaceItem(SAMPLE_SPACES[1]), SAMPLE_SPACES[1]);
  assert.equal(parseUpstreamSpaceItem([]), null);

  for (const invalidQuota of [0, -1, 1.5, "1024", true, MAX_SAFE_STORAGE_QUOTA_BYTES + 1]) {
    assert.equal(
      parseUpstreamSpaceItem({ ...SAMPLE_SPACES[0], maxStorageBytes: invalidQuota }),
      null,
      `Expected null for invalid maxStorageBytes=${String(invalidQuota)}`,
    );
  }

  assert.equal(parseUpstreamSpacesList({ spaces: [] }), null);
  assert.equal(parseUpstreamSpacesList([null]), null);
  assert.equal(
    parseUpstreamSpacesList([
      {
        id: "not-a-uuid",
        slug: "default",
        name: "Default Space",
        createdAt: "2026-12-29T10:00:00Z",
        updatedAt: "2026-12-29T10:00:00Z",
      },
    ]),
    null,
  );
  assert.equal(
    parseUpstreamSpacesList([
      {
        id: DEFAULT_SPACE_ID,
        slug: "   ",
        name: "Default Space",
        createdAt: "2026-12-29T10:00:00Z",
        updatedAt: "2026-12-29T10:00:00Z",
      },
    ]),
    null,
  );
  assert.equal(
    parseUpstreamSpacesList([
      {
        id: DEFAULT_SPACE_ID,
        slug: "default",
        name: "",
        createdAt: "2026-12-29T10:00:00Z",
        updatedAt: "2026-12-29T10:00:00Z",
      },
    ]),
    null,
  );
  assert.equal(
    parseUpstreamSpacesList([
      {
        id: DEFAULT_SPACE_ID,
        slug: "default",
        name: "Default Space",
        createdAt: "",
        updatedAt: "2026-12-29T10:00:00Z",
      },
    ]),
    null,
  );
  assert.equal(
    parseUpstreamSpacesList([
      {
        id: DEFAULT_SPACE_ID,
        slug: "default",
        name: "Default Space",
        createdAt: "2026-12-29T10:00:00Z",
        updatedAt: 123,
      },
    ]),
    null,
  );
});

test("parseSpacesDirectoryResponse validates defaultSpaceId and spaces list", () => {
  assert.deepEqual(
    parseSpacesDirectoryResponse({
      defaultSpaceId: ` ${DEFAULT_SPACE_ID} `,
      spaces: SAMPLE_SPACES,
    }),
    {
      defaultSpaceId: DEFAULT_SPACE_ID,
      spaces: SAMPLE_SPACES,
    },
  );
  assert.equal(parseSpacesDirectoryResponse(null), null);
  assert.equal(parseSpacesDirectoryResponse({ defaultSpaceId: "invalid", spaces: [] }), null);
  assert.equal(parseSpacesDirectoryResponse({ defaultSpaceId: DEFAULT_SPACE_ID, spaces: {} }), null);
});

test("findSpaceById, isSpaceRegistered, and buildSpaceSelectOptions handle registered, unregistered, and uppercase UUIDs", () => {
  assert.equal(findSpaceById(SAMPLE_SPACES, "00000000-0000-0000-0000-00000000000A")?.slug, "marketing");
  assert.equal(isSpaceRegistered(SAMPLE_SPACES, "00000000-0000-0000-0000-00000000000A"), true);
  assert.equal(isSpaceRegistered(SAMPLE_SPACES, "99999999-9999-9999-9999-999999999999"), false);

  assert.deepEqual(
    buildSpaceSelectOptions(SAMPLE_SPACES, DEFAULT_SPACE_ID, DEFAULT_SPACE_ID, true),
    [
      {
        id: DEFAULT_SPACE_ID,
        label: "Default Space (default) — デフォルト",
        isDefault: true,
        isRegistered: true,
      },
      {
        id: "00000000-0000-0000-0000-00000000000a",
        label: "Marketing Team (marketing)",
        isDefault: false,
        isRegistered: true,
      },
    ],
  );

  const unregisteredDefault = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
  assert.deepEqual(
    buildSpaceSelectOptions([], unregisteredDefault, unregisteredDefault, false),
    [
      {
        id: unregisteredDefault,
        label: `${unregisteredDefault} — デフォルト`,
        isDefault: true,
        isRegistered: false,
      },
    ],
  );
  assert.deepEqual(
    buildSpaceSelectOptions(SAMPLE_SPACES, unregisteredDefault, unregisteredDefault, true),
    [
      {
        id: unregisteredDefault,
        label: `${unregisteredDefault}（未登録・デフォルト指定）`,
        isDefault: true,
        isRegistered: false,
      },
      {
        id: DEFAULT_SPACE_ID,
        label: "Default Space (default)",
        isDefault: false,
        isRegistered: true,
      },
      {
        id: "00000000-0000-0000-0000-00000000000a",
        label: "Marketing Team (marketing)",
        isDefault: false,
        isRegistered: true,
      },
    ],
  );

  const upperId = "00000000-0000-0000-0000-00000000000A";
  assert.deepEqual(
    buildSpaceSelectOptions(SAMPLE_SPACES, ` ${upperId} `, ` ${upperId} `, true),
    [
      {
        id: DEFAULT_SPACE_ID,
        label: "Default Space (default)",
        isDefault: false,
        isRegistered: true,
      },
      {
        id: upperId,
        label: "Marketing Team (marketing) — デフォルト",
        isDefault: true,
        isRegistered: true,
      },
    ],
  );
});

test("isValidSpaceSlug and suggestSpaceSlug validate and normalize slugs", () => {
  assert.equal(isValidSpaceSlug("a"), true);
  assert.equal(isValidSpaceSlug("marketing-assets-2026"), true);
  assert.equal(isValidSpaceSlug("a".repeat(MAX_SPACE_SLUG_LENGTH)), true);

  for (const invalid of ["", "UPPER", "under_score", "-lead", "trail-", "a--b", "a b", "日本語", "a".repeat(MAX_SPACE_SLUG_LENGTH + 1)]) {
    assert.equal(isValidSpaceSlug(invalid), false, `Expected false for slug=${invalid}`);
  }

  assert.equal(suggestSpaceSlug("  Marketing Assets 2026!  "), "marketing-assets-2026");
  assert.equal(suggestSpaceSlug("日本語テスト"), "");
  const longSlug = suggestSpaceSlug(`${"abc-".repeat(20)}end`);
  assert.ok(longSlug.length <= MAX_SPACE_SLUG_LENGTH);
  assert.equal(longSlug.endsWith("-"), false);
});

test("parseQuotaInputToBytes converts MB and GB inputs and rejects invalid values", () => {
  assert.deepEqual(parseQuotaInputToBytes("", "GB"), { bytes: null, error: null });
  assert.deepEqual(parseQuotaInputToBytes("   ", "MB"), { bytes: null, error: null });
  assert.deepEqual(parseQuotaInputToBytes("512", "MB"), { bytes: 512 * 1024 * 1024, error: null });
  assert.deepEqual(parseQuotaInputToBytes("1.5", "GB"), { bytes: 1.5 * 1024 * 1024 * 1024, error: null });

  for (const invalid of ["0", "-1", "abc", "1e5", "0.0000000001", "9999999999"]) {
    const result = parseQuotaInputToBytes(invalid, "GB");
    assert.equal(result.bytes, null, `Expected null bytes for input=${invalid}`);
    assert.ok(result.error !== null && result.error.length > 0, `Expected error for input=${invalid}`);
  }
});

test("validateCreateSpacePayload validates name, slug, and maxStorageBytes strictly", () => {
  assert.deepEqual(
    validateCreateSpacePayload({ slug: "  my-space  ", name: "  My Space  " }),
    { data: { slug: "my-space", name: "My Space", maxStorageBytes: null }, error: null },
  );
  assert.deepEqual(
    validateCreateSpacePayload({ slug: "video", name: "Video", maxStorageBytes: 1024 }),
    { data: { slug: "video", name: "Video", maxStorageBytes: 1024 }, error: null },
  );
  assert.deepEqual(
    validateCreateSpacePayload({ slug: "s", name: "N".repeat(MAX_SPACE_NAME_LENGTH), maxStorageBytes: MAX_SAFE_STORAGE_QUOTA_BYTES }),
    { data: { slug: "s", name: "N".repeat(MAX_SPACE_NAME_LENGTH), maxStorageBytes: MAX_SAFE_STORAGE_QUOTA_BYTES }, error: null },
  );

  const invalidCases: unknown[] = [
    null,
    [],
    { slug: 123, name: "Ok" },
    { slug: "Bad_Slug", name: "Ok" },
    { slug: "ok", name: 123 },
    { slug: "ok", name: "   " },
    { slug: "ok", name: "line\nbreak" },
    { slug: "ok", name: "N".repeat(MAX_SPACE_NAME_LENGTH + 1) },
    { slug: "ok", name: "Ok", maxStorageBytes: 0 },
    { slug: "ok", name: "Ok", maxStorageBytes: -5 },
    { slug: "ok", name: "Ok", maxStorageBytes: 12.5 },
    { slug: "ok", name: "Ok", maxStorageBytes: "100" },
    { slug: "ok", name: "Ok", maxStorageBytes: MAX_SAFE_STORAGE_QUOTA_BYTES + 1 },
  ];

  for (const payload of invalidCases) {
    const result = validateCreateSpacePayload(payload);
    assert.equal(result.data, null, `Expected invalid for payload=${JSON.stringify(payload)}`);
    assert.ok(result.error !== null && result.error.length > 0);
  }
});
