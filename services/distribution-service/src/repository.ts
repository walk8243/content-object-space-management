import { SQL } from "bun";

export interface ResolvedMediaRecord {
  readonly jobId: string;
  readonly storageBucket: string;
  readonly storageObjectKey: string;
  readonly filename: string | null;
  readonly contentType: string | null;
  readonly sizeBytes: number | null;
}

export interface MediaMetadataRepository {
  findReadyObjectType(spaceId: string, objectId: string, typeName: string): Promise<ResolvedMediaRecord | null>;
  close(): Promise<void>;
}

interface MediaRow {
  jobId: string;
  storageBucket: string;
  storageObjectKey: string;
  filename: string | null;
  contentType: string | null;
  sizeBytes: string | number | null;
}

function parseNonNegativeSize(raw: string | number | null): number | null {
  if (raw === null || raw === undefined) {
    return null;
  }
  const value = typeof raw === "number" ? raw : Number(raw);
  if (!Number.isSafeInteger(value) || value < 0) {
    return null;
  }
  return value;
}

/**
 * Read-only PostgreSQL metadata repository backed by Bun's built-in lazy SQL client.
 * Contains strictly SELECT queries; all writes belong exclusively to Ingestion API.
 */
export class BunSqlMediaMetadataRepository implements MediaMetadataRepository {
  private readonly sql: SQL;

  constructor(databaseUrl: string) {
    this.sql = new SQL(databaseUrl);
  }

  async findReadyObjectType(
    spaceId: string,
    objectId: string,
    typeName: string,
  ): Promise<ResolvedMediaRecord | null> {
    const rows = await this.sql<MediaRow[]>`
      SELECT
        t.job_id::text AS "jobId",
        t.storage_bucket AS "storageBucket",
        t.storage_object_key AS "storageObjectKey",
        t.filename AS "filename",
        t.content_type AS "contentType",
        t.size_bytes::text AS "sizeBytes"
      FROM objects o
      INNER JOIN object_types t ON t.object_id = o.id
      WHERE o.space_id = ${spaceId}::uuid
        AND o.id = ${objectId}::uuid
        AND o.status = 'active'
        AND t.type_name = ${typeName}
        AND t.status = 'ready'
        AND t.storage_object_key IS NOT NULL
      LIMIT 1
    `;

    const row = rows[0];
    if (!row) {
      return null;
    }

    return {
      jobId: row.jobId,
      storageBucket: row.storageBucket,
      storageObjectKey: row.storageObjectKey,
      filename: row.filename,
      contentType: row.contentType,
      sizeBytes: parseNonNegativeSize(row.sizeBytes),
    };
  }

  async close(): Promise<void> {
    await this.sql.close({ timeout: 5 });
  }
}
