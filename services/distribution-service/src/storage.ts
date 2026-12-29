export type StorageFetchResult =
  | {
      readonly kind: "ok";
      readonly body: ReadableStream<Uint8Array> | null;
      readonly contentType: string | null;
      readonly contentLength: string | null;
    }
  | { readonly kind: "not_found" }
  | { readonly kind: "error"; readonly message: string };

export interface VerifiedStorageReader {
  openObject(objectKey: string, method: "GET" | "HEAD"): Promise<StorageFetchResult>;
}

const DEFAULT_FETCH_TIMEOUT_MS = 30_000;

/**
 * Read-only Cloud Storage JSON API v1 client locked to the configured Verified bucket.
 */
export class GcsHttpStorageReader implements VerifiedStorageReader {
  private readonly baseUrl: string;
  private readonly verifiedBucket: string;
  private readonly timeoutMs: number;

  constructor(baseUrl: string, verifiedBucket: string, timeoutMs: number = DEFAULT_FETCH_TIMEOUT_MS) {
    this.baseUrl = baseUrl;
    this.verifiedBucket = verifiedBucket;
    this.timeoutMs = timeoutMs;
  }

  async openObject(objectKey: string, method: "GET" | "HEAD"): Promise<StorageFetchResult> {
    const encodedBucket = encodeURIComponent(this.verifiedBucket);
    const encodedKey = encodeURIComponent(objectKey);
    const url = `${this.baseUrl}/storage/v1/b/${encodedBucket}/o/${encodedKey}?alt=media`;

    let response: Response;
    try {
      // Use GET upstream for emulator compatibility; cancel body immediately for HEAD requests.
      response = await fetch(url, {
        method: "GET",
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (error: unknown) {
      return {
        kind: "error",
        message: error instanceof Error ? error.message : String(error),
      };
    }

    if (response.status === 404) {
      await response.body?.cancel();
      return { kind: "not_found" };
    }

    if (!response.ok) {
      await response.body?.cancel();
      return {
        kind: "error",
        message: `upstream storage returned HTTP ${response.status}`,
      };
    }

    const contentType = response.headers.get("content-type");
    const contentLength = response.headers.get("content-length");

    if (method === "HEAD") {
      await response.body?.cancel();
      return {
        kind: "ok",
        body: null,
        contentType,
        contentLength,
      };
    }

    return {
      kind: "ok",
      body: response.body,
      contentType,
      contentLength,
    };
  }
}
