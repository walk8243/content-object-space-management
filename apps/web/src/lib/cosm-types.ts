export const MAX_UPLOAD_SIZE_BYTES = 10 * 1024 * 1024;
export const SUPPORTED_IMAGE_MIME_TYPES = [
  "image/jpeg",
  "image/png",
  "image/webp",
] as const;

const SUPPORTED_IMAGE_MIME_SET = new Set<string>(SUPPORTED_IMAGE_MIME_TYPES);
const SUPPORTED_IMAGE_EXTENSION_REGEX = /\.(?:jpe?g|png|webp)$/i;
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TYPE_NAME_REGEX = /^[a-z0-9_]{1,64}$/;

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
  if (bytes < 1024) {
    return `${bytes} B`;
  }
  if (bytes < 1024 * 1024) {
    return `${(bytes / 1024).toFixed(1)} KB`;
  }
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}
