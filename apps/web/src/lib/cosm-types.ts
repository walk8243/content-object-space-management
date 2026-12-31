export const MAX_UPLOAD_SIZE_BYTES = 10 * 1024 * 1024;
export const MAX_SPACE_SLUG_LENGTH = 64;
export const MAX_SPACE_NAME_LENGTH = 255;
export const MAX_SAFE_STORAGE_QUOTA_BYTES = Number.MAX_SAFE_INTEGER;
export const SUPPORTED_IMAGE_MIME_TYPES = [
  "image/jpeg",
  "image/png",
  "image/webp",
] as const;

const SUPPORTED_IMAGE_MIME_SET = new Set<string>(SUPPORTED_IMAGE_MIME_TYPES);
const SUPPORTED_IMAGE_EXTENSION_REGEX = /\.(?:jpe?g|png|webp)$/i;
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TYPE_NAME_REGEX = /^[a-z0-9_]{1,64}$/;
const SPACE_SLUG_REGEX = /^[a-z0-9]+(?:-[a-z0-9]+)*$/;
const POSITIVE_DECIMAL_REGEX = /^\d+(?:\.\d+)?$/;
const BYTES_PER_KB = 1024;
const BYTES_PER_MB = 1024 * 1024;
const BYTES_PER_GB = 1024 * 1024 * 1024;
const BYTES_PER_TB = 1024 * 1024 * 1024 * 1024;

export type ConversionStatus = "pending" | "processing" | "ready" | "failed";
export type ObjectStatus = "active" | "archived" | "deleted";

export interface CosmObjectType {
  readonly id: string;
  readonly typeName: string;
  readonly jobId: string;
  readonly status: ConversionStatus;
  readonly storageBucket: string;
  readonly storageObjectKey: string | null;
  readonly filename: string | null;
  readonly contentType: string | null;
  readonly sizeBytes: number | null;
  readonly errorMessage: string | null;
  readonly metadata: Record<string, unknown>;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface CosmObjectItem {
  readonly id: string;
  readonly spaceId: string;
  readonly name: string;
  readonly originalContentType: string;
  readonly status: ObjectStatus;
  readonly metadata: Record<string, unknown>;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly types: readonly CosmObjectType[];
}

export interface CosmSpaceItem {
  readonly id: string;
  readonly slug: string;
  readonly name: string;
  readonly maxStorageBytes: number | null;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export type StorageQuotaUnit = "MB" | "GB";

export interface CreateSpaceInput {
  readonly slug: string;
  readonly name: string;
  readonly maxStorageBytes: number | null;
}

export interface SpacesDirectoryResponse {
  readonly defaultSpaceId: string;
  readonly spaces: readonly CosmSpaceItem[];
}

export interface SpaceSelectOption {
  readonly id: string;
  readonly label: string;
  readonly isDefault: boolean;
  readonly isRegistered: boolean;
}

export interface ApiErrorPayload {
  readonly error?: string;
  readonly message?: string;
  readonly timestamp?: string;
}

export interface UploadFileCandidate {
  readonly name?: string;
  readonly type?: string;
  readonly size: number;
}

export function isValidUuid(value: string): boolean {
  return UUID_REGEX.test(value);
}

export function isValidTypeName(value: string): boolean {
  return TYPE_NAME_REGEX.test(value);
}

export function isValidSpaceSlug(value: string): boolean {
  return value.length >= 1 && value.length <= MAX_SPACE_SLUG_LENGTH && SPACE_SLUG_REGEX.test(value);
}

export function suggestSpaceSlug(name: string): string {
  const collapsed = name
    .toLowerCase()
    .replaceAll(/[^a-z0-9]+/g, "-")
    .replaceAll(/^-+|-+$/g, "");
  return collapsed.slice(0, MAX_SPACE_SLUG_LENGTH).replaceAll(/-+$/g, "");
}

function containsIsoControlChar(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if ((code >= 0x00 && code <= 0x1f) || (code >= 0x7f && code <= 0x9f)) {
      return true;
    }
  }
  return false;
}

export function parseQuotaInputToBytes(
  rawInput: string,
  unit: StorageQuotaUnit,
): { readonly bytes: number | null; readonly error: string | null } {
  const trimmed = rawInput.trim();
  if (trimmed.length === 0) {
    return { bytes: null, error: null };
  }
  if (!POSITIVE_DECIMAL_REGEX.test(trimmed)) {
    return { bytes: null, error: "ストレージ容量上限は正の数値で入力してください。" };
  }

  const parsed = Number(trimmed);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    return { bytes: null, error: "ストレージ容量上限は 0 より大きい数値で入力してください。" };
  }

  const multiplier = unit === "GB" ? BYTES_PER_GB : BYTES_PER_MB;
  const rawBytes = parsed * multiplier;
  const bytes = Math.round(rawBytes);
  if (!Number.isFinite(rawBytes) || !Number.isSafeInteger(bytes) || bytes < 1) {
    return {
      bytes: null,
      error: `ストレージ容量上限は 1 バイト以上、${MAX_SAFE_STORAGE_QUOTA_BYTES} バイト以下の範囲で指定してください。`,
    };
  }

  return { bytes, error: null };
}

export function validateCreateSpacePayload(
  payload: unknown,
): { readonly data: CreateSpaceInput | null; readonly error: string | null } {
  if (typeof payload !== "object" || payload === null || Array.isArray(payload)) {
    return { data: null, error: "リクエストボディは JSON オブジェクトである必要があります。" };
  }

  const record = payload as Record<string, unknown>;
  if (typeof record.slug !== "string") {
    return { data: null, error: "slug は必須の文字列です。" };
  }
  const slug = record.slug.trim();
  if (!isValidSpaceSlug(slug)) {
    return {
      data: null,
      error: `slug は半角英小文字・数字・単一ハイフンの 1〜${MAX_SPACE_SLUG_LENGTH} 文字で指定してください。`,
    };
  }

  if (typeof record.name !== "string") {
    return { data: null, error: "表示名は必須の文字列です。" };
  }
  const name = record.name.trim();
  if (name.length < 1 || name.length > MAX_SPACE_NAME_LENGTH) {
    return {
      data: null,
      error: `表示名は 1〜${MAX_SPACE_NAME_LENGTH} 文字で指定してください。`,
    };
  }
  if (containsIsoControlChar(name)) {
    return { data: null, error: "表示名に制御文字を含めることはできません。" };
  }

  let maxStorageBytes: number | null = null;
  if (record.maxStorageBytes !== undefined && record.maxStorageBytes !== null) {
    const rawQuota = record.maxStorageBytes;
    if (
      typeof rawQuota !== "number" ||
      !Number.isSafeInteger(rawQuota) ||
      rawQuota < 1 ||
      rawQuota > MAX_SAFE_STORAGE_QUOTA_BYTES
    ) {
      return {
        data: null,
        error: `maxStorageBytes は null または 1〜${MAX_SAFE_STORAGE_QUOTA_BYTES} の整数で指定してください。`,
      };
    }
    maxStorageBytes = rawQuota;
  }

  return {
    data: { slug, name, maxStorageBytes },
    error: null,
  };
}

function readNonEmptyString(value: unknown): string | null {
  if (typeof value !== "string") {
    return null;
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : null;
}

export function parseUpstreamSpaceItem(item: unknown): CosmSpaceItem | null {
  if (typeof item !== "object" || item === null || Array.isArray(item)) {
    return null;
  }

  const record = item as Record<string, unknown>;
  const id = readNonEmptyString(record.id);
  const slug = readNonEmptyString(record.slug);
  const name = readNonEmptyString(record.name);
  const createdAt = readNonEmptyString(record.createdAt);
  const updatedAt = readNonEmptyString(record.updatedAt);

  if (!id || !isValidUuid(id) || !slug || !name || !createdAt || !updatedAt) {
    return null;
  }

  let maxStorageBytes: number | null = null;
  if (record.maxStorageBytes !== undefined && record.maxStorageBytes !== null) {
    const rawQuota = record.maxStorageBytes;
    if (
      typeof rawQuota !== "number" ||
      !Number.isSafeInteger(rawQuota) ||
      rawQuota < 1 ||
      rawQuota > MAX_SAFE_STORAGE_QUOTA_BYTES
    ) {
      return null;
    }
    maxStorageBytes = rawQuota;
  }

  return { id, slug, name, maxStorageBytes, createdAt, updatedAt };
}

export function parseUpstreamSpacesList(payload: unknown): CosmSpaceItem[] | null {
  if (!Array.isArray(payload)) {
    return null;
  }

  const parsed: CosmSpaceItem[] = [];
  for (const item of payload) {
    const space = parseUpstreamSpaceItem(item);
    if (!space) {
      return null;
    }
    parsed.push(space);
  }

  return parsed;
}

export function parseSpacesDirectoryResponse(payload: unknown): SpacesDirectoryResponse | null {
  if (typeof payload !== "object" || payload === null) {
    return null;
  }
  const record = payload as Record<string, unknown>;
  const defaultSpaceId = readNonEmptyString(record.defaultSpaceId);
  const spaces = parseUpstreamSpacesList(record.spaces);
  if (!defaultSpaceId || !isValidUuid(defaultSpaceId) || spaces === null) {
    return null;
  }

  return { defaultSpaceId, spaces };
}

export function findSpaceById(
  spaces: readonly CosmSpaceItem[],
  spaceId: string,
): CosmSpaceItem | undefined {
  const target = spaceId.trim().toLowerCase();
  return spaces.find((space) => space.id.toLowerCase() === target);
}

export function isSpaceRegistered(spaces: readonly CosmSpaceItem[], spaceId: string): boolean {
  return findSpaceById(spaces, spaceId) !== undefined;
}

export function buildSpaceSelectOptions(
  spaces: readonly CosmSpaceItem[],
  selectedSpaceId: string,
  defaultSpaceId: string,
  hasLoadedSpaces: boolean,
): SpaceSelectOption[] {
  const normalizedSelectedId = selectedSpaceId.trim();
  const selectedLower = normalizedSelectedId.toLowerCase();
  const defaultLower = defaultSpaceId.trim().toLowerCase();
  const matchedSelected = findSpaceById(spaces, normalizedSelectedId);

  const options: SpaceSelectOption[] = spaces.map((space) => {
    const spaceLower = space.id.toLowerCase();
    const isSelectedMatch = spaceLower === selectedLower;
    const isDefault = spaceLower === defaultLower;
    return {
      id: isSelectedMatch ? normalizedSelectedId : space.id,
      label: `${space.name} (${space.slug})${isDefault ? " — デフォルト" : ""}`,
      isDefault,
      isRegistered: true,
    };
  });

  if (!matchedSelected) {
    const isDefault = selectedLower === defaultLower;
    const label = hasLoadedSpaces
      ? `${normalizedSelectedId}（未登録${isDefault ? "・デフォルト指定" : ""}）`
      : `${normalizedSelectedId}${isDefault ? " — デフォルト" : ""}`;
    options.unshift({
      id: normalizedSelectedId,
      label,
      isDefault,
      isRegistered: false,
    });
  }

  return options;
}

export function validateUploadFile(file: UploadFileCandidate): string | null {
  if (file.size <= 0) {
    return "空のファイルはアップロードできません。";
  }
  if (file.size > MAX_UPLOAD_SIZE_BYTES) {
    return "ファイルサイズが大きすぎます（上限: 10 MB）。";
  }

  const normalizedType = (file.type ?? "").split(";")[0]?.trim().toLowerCase() ?? "";
  if (normalizedType.length > 0) {
    if (!SUPPORTED_IMAGE_MIME_SET.has(normalizedType)) {
      return "対応していない形式です。JPEG / PNG / WebP 画像を選択してください。";
    }
    return null;
  }

  const filename = (file.name ?? "").trim();
  if (!SUPPORTED_IMAGE_EXTENSION_REGEX.test(filename)) {
    return "対応していない形式です。JPEG / PNG / WebP 画像を選択してください。";
  }

  return null;
}

export function hasActiveConversions(objects: readonly CosmObjectItem[]): boolean {
  return objects.some((obj) =>
    obj.types.some((type) => type.status === "pending" || type.status === "processing"),
  );
}

export function buildDistributionMediaPath(
  spaceId: string,
  objectId: string,
  typeName: string,
  cacheKey?: string,
): string {
  const basePath = `/api/media/${encodeURIComponent(spaceId)}/${encodeURIComponent(objectId)}/${encodeURIComponent(typeName)}`;
  if (!cacheKey) {
    return basePath;
  }
  return `${basePath}?v=${encodeURIComponent(cacheKey)}`;
}

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || !Number.isFinite(bytes) || bytes < 0) {
    return "-";
  }
  if (bytes < BYTES_PER_KB) {
    return `${bytes} B`;
  }
  if (bytes < BYTES_PER_MB) {
    return `${(bytes / BYTES_PER_KB).toFixed(1)} KB`;
  }
  if (bytes < BYTES_PER_GB) {
    return `${(bytes / BYTES_PER_MB).toFixed(2)} MB`;
  }
  if (bytes < BYTES_PER_TB) {
    return `${(bytes / BYTES_PER_GB).toFixed(2)} GB`;
  }
  return `${(bytes / BYTES_PER_TB).toFixed(2)} TB`;
}

export function formatSpaceQuota(maxStorageBytes: number | null | undefined): string {
  if (maxStorageBytes === null || maxStorageBytes === undefined) {
    return "無制限";
  }
  return formatBytes(maxStorageBytes);
}
