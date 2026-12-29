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
  MAX_UPLOAD_SIZE_BYTES,
  buildDistributionMediaPath,
  buildSpaceSelectOptions,
  findSpaceById,
  formatBytes,
  hasActiveConversions,
  isSpaceRegistered,
  isValidTypeName,
  isValidUuid,
  parseSpacesDirectoryResponse,
  parseUpstreamSpacesList,
  validateUploadFile,
  type CosmObjectItem,
  type CosmSpaceItem,
} from "./cosm-types.ts";

function sampleObject(statuses: readonly ("pending" | "processing" | "ready" | "failed")[]): CosmObjectItem {
  return {
    id: "11111111-1111-1111-1111-111111111111",
    spaceId: DEFAULT_SPACE_ID,
    name: "sample.png",
    originalContentType: "image/png",
    status: "active",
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

test("hasActiveConversions detects pending and processing types only", () => {
  assert.equal(hasActiveConversions([]), false);
  assert.equal(hasActiveConversions([sampleObject(["ready", "ready"])]), false);
  assert.equal(hasActiveConversions([sampleObject(["ready", "failed"])]), false);
  assert.equal(hasActiveConversions([sampleObject(["ready", "pending"])]), true);
  assert.equal(hasActiveConversions([sampleObject(["ready", "processing"])]), true);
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

test("formatBytes formats byte sizes cleanly", () => {
  assert.equal(formatBytes(null), "-");
  assert.equal(formatBytes(512), "512 B");
  assert.equal(formatBytes(2048), "2.0 KB");
  assert.equal(formatBytes(5 * 1024 * 1024), "5.00 MB");
});

const SAMPLE_SPACES: readonly CosmSpaceItem[] = [
  {
    id: DEFAULT_SPACE_ID,
    slug: "default",
    name: "Default Space",
    createdAt: "2026-12-29T10:00:00Z",
    updatedAt: "2026-12-29T10:00:00Z",
  },
  {
    id: "00000000-0000-0000-0000-00000000000a",
    slug: "marketing",
    name: "Marketing Team",
    createdAt: "2026-12-29T11:00:00Z",
    updatedAt: "2026-12-29T11:00:00Z",
  },
];

test("parseUpstreamSpacesList accepts empty and valid arrays and rejects malformed payloads", () => {
  assert.deepEqual(parseUpstreamSpacesList([]), []);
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
