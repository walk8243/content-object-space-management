package xyz.walk8243.cosm.ingestion.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.domain.ConversionStatus;
import xyz.walk8243.cosm.ingestion.domain.CosmObject;
import xyz.walk8243.cosm.ingestion.domain.ObjectStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;

@Repository
@RequiredArgsConstructor
public class CosmObjectRepository {

	private static final TypeReference<Map<String, Object>> MAP_TYPE_REF = new TypeReference<>() {
	};

	private final JdbcClient jdbcClient;
	private final ObjectMapper objectMapper;

	public void insertObjectWithTypes(CosmObject object, List<ObjectType> types) {
		jdbcClient.sql("""
						INSERT INTO objects (
							id, space_id, name, original_content_type, status, metadata,
							upload_expires_at, created_at, updated_at
						)
						VALUES (
							:id, :spaceId, :name, :originalContentType, :status, CAST(:metadata AS jsonb),
							:uploadExpiresAt, :createdAt, :updatedAt
						)
						""")
				.param("id", object.id())
				.param("spaceId", object.spaceId())
				.param("name", object.name())
				.param("originalContentType", object.originalContentType())
				.param("status", object.status().value())
				.param("metadata", toJson(object.metadata()))
				.param("uploadExpiresAt", toOffsetDateTime(object.uploadExpiresAt()))
				.param("createdAt", toOffsetDateTime(object.createdAt()))
				.param("updatedAt", toOffsetDateTime(object.updatedAt()))
				.update();

		for (ObjectType type : types) {
			jdbcClient.sql("""
							INSERT INTO object_types (
								id, object_id, type_name, job_id, status, storage_bucket,
								storage_object_key, filename, content_type, size_bytes, error_message,
								metadata, created_at, updated_at
							)
							VALUES (
								:id, :objectId, :typeName, :jobId, :status, :storageBucket,
								:storageObjectKey, :filename, :contentType, :sizeBytes, :errorMessage,
								CAST(:metadata AS jsonb), :createdAt, :updatedAt
							)
							""")
					.param("id", type.id())
					.param("objectId", type.objectId())
					.param("typeName", type.typeName())
					.param("jobId", type.jobId())
					.param("status", type.status().value())
					.param("storageBucket", type.storageBucket())
					.param("storageObjectKey", type.storageObjectKey())
					.param("filename", type.filename())
					.param("contentType", type.contentType())
					.param("sizeBytes", type.sizeBytes())
					.param("errorMessage", type.errorMessage())
					.param("metadata", toJson(type.metadata()))
					.param("createdAt", OffsetDateTime.from(type.createdAt().atOffset(java.time.ZoneOffset.UTC)))
					.param("updatedAt", OffsetDateTime.from(type.updatedAt().atOffset(java.time.ZoneOffset.UTC)))
					.update();
		}
	}

	public List<CosmObject> findBySpaceId(UUID spaceId) {
		List<ObjectRow> objectRows = jdbcClient.sql("""
						SELECT id, space_id, name, original_content_type, status, metadata,
						       upload_expires_at, created_at, updated_at
						FROM objects
						WHERE space_id = :spaceId
						ORDER BY created_at DESC, id DESC
						""")
				.param("spaceId", spaceId)
				.query(this::mapObjectRow)
				.list();

		if (objectRows.isEmpty()) {
			return List.of();
		}

		List<UUID> objectIds = objectRows.stream().map(ObjectRow::id).toList();
		Map<UUID, List<ObjectType>> typesByObjectId = fetchTypesByObjectIds(objectIds);

		return objectRows.stream()
				.map(row -> row.toDomain(typesByObjectId.getOrDefault(row.id(), List.of())))
				.toList();
	}

	public Optional<CosmObject> findBySpaceIdAndObjectId(UUID spaceId, UUID objectId) {
		Optional<ObjectRow> objectRow = jdbcClient.sql("""
						SELECT id, space_id, name, original_content_type, status, metadata,
						       upload_expires_at, created_at, updated_at
						FROM objects
						WHERE space_id = :spaceId AND id = :objectId
						""")
				.param("spaceId", spaceId)
				.param("objectId", objectId)
				.query(this::mapObjectRow)
				.optional();

		if (objectRow.isEmpty()) {
			return Optional.empty();
		}

		List<ObjectType> types = fetchTypesByObjectIds(List.of(objectId))
				.getOrDefault(objectId, List.of());
		return Optional.of(objectRow.get().toDomain(types));
	}

	public Optional<ObjectType> findTypeByJobId(UUID jobId) {
		return jdbcClient.sql("""
						SELECT id, object_id, type_name, job_id, status, storage_bucket,
						       storage_object_key, filename, content_type, size_bytes, error_message,
						       metadata, created_at, updated_at
						FROM object_types
						WHERE job_id = :jobId
						""")
				.param("jobId", jobId)
				.query(this::mapObjectType)
				.optional();
	}

	public int markTypeProcessing(UUID jobId) {
		return jdbcClient.sql("""
						UPDATE object_types
						SET status = 'processing',
						    updated_at = NOW()
						WHERE job_id = :jobId
						  AND status = 'pending'
						""")
				.param("jobId", jobId)
				.update();
	}

	public int markTypeReady(
			UUID jobId,
			String storageBucket,
			String storageObjectKey,
			String filename,
			String contentType,
			Long sizeBytes,
			Map<String, Object> metadata
	) {
		return jdbcClient.sql("""
						UPDATE object_types
						SET status = 'ready',
						    storage_bucket = COALESCE(:storageBucket, storage_bucket),
						    storage_object_key = :storageObjectKey,
						    filename = COALESCE(:filename, filename),
						    content_type = COALESCE(:contentType, content_type),
						    size_bytes = :sizeBytes,
						    error_message = NULL,
						    metadata = CAST(:metadata AS jsonb),
						    updated_at = NOW()
						WHERE job_id = :jobId
						  AND status NOT IN ('ready', 'failed')
						""")
				.param("jobId", jobId)
				.param("storageBucket", storageBucket)
				.param("storageObjectKey", storageObjectKey)
				.param("filename", filename)
				.param("contentType", contentType)
				.param("sizeBytes", sizeBytes)
				.param("metadata", toJson(metadata))
				.update();
	}

	public int markTypeFailed(UUID jobId, String errorMessage) {
		return jdbcClient.sql("""
						UPDATE object_types
						SET status = 'failed',
						    error_message = :errorMessage,
						    updated_at = NOW()
						WHERE job_id = :jobId
						  AND status NOT IN ('ready', 'failed')
						""")
				.param("jobId", jobId)
				.param("errorMessage", errorMessage)
				.update();
	}

	public Optional<ObjectStatus> findObjectStatus(UUID spaceId, UUID objectId) {
		return jdbcClient.sql("""
						SELECT status
						FROM objects
						WHERE space_id = :spaceId AND id = :objectId
						""")
				.param("spaceId", spaceId)
				.param("objectId", objectId)
				.query((rs, rowNum) -> ObjectStatus.fromValue(rs.getString("status")))
				.optional();
	}

	public int markObjectActiveFromQuarantined(UUID spaceId, UUID objectId) {
		return jdbcClient.sql("""
						UPDATE objects
						SET status = 'active',
						    upload_expires_at = NULL,
						    updated_at = NOW()
						WHERE id = :objectId
						  AND space_id = :spaceId
						  AND status = 'quarantined'
						""")
				.param("objectId", objectId)
				.param("spaceId", spaceId)
				.update();
	}

	public int markObjectRejectedFromQuarantined(UUID spaceId, UUID objectId) {
		return jdbcClient.sql("""
						UPDATE objects
						SET status = 'rejected',
						    upload_expires_at = NULL,
						    updated_at = NOW()
						WHERE id = :objectId
						  AND space_id = :spaceId
						  AND status = 'quarantined'
						""")
				.param("objectId", objectId)
				.param("spaceId", spaceId)
				.update();
	}

	public int markObjectRejectedOnInconsistentClean(UUID spaceId, UUID objectId) {
		return jdbcClient.sql("""
						UPDATE objects
						SET status = 'rejected',
						    upload_expires_at = NULL,
						    updated_at = NOW()
						WHERE id = :objectId
						  AND space_id = :spaceId
						  AND status = 'active'
						""")
				.param("objectId", objectId)
				.param("spaceId", spaceId)
				.update();
	}

	public int markOriginalTypeReadyFromPending(
			UUID objectId,
			UUID originalJobId,
			String verifiedBucket,
			String objectKey,
			String contentType,
			Long sizeBytes
	) {
		return jdbcClient.sql("""
						UPDATE object_types
						SET status = 'ready',
						    storage_bucket = :verifiedBucket,
						    storage_object_key = :objectKey,
						    content_type = COALESCE(:contentType, content_type),
						    size_bytes = COALESCE(:sizeBytes, size_bytes),
						    error_message = NULL,
						    updated_at = NOW()
						WHERE object_id = :objectId
						  AND job_id = :originalJobId
						  AND type_name = 'original'
						  AND status = 'pending'
						""")
				.param("objectId", objectId)
				.param("originalJobId", originalJobId)
				.param("verifiedBucket", verifiedBucket)
				.param("objectKey", objectKey)
				.param("contentType", contentType)
				.param("sizeBytes", sizeBytes)
				.update();
	}

	public List<ObjectType> findPendingDerivedTypesByObjectId(UUID objectId) {
		return jdbcClient.sql("""
						SELECT id, object_id, type_name, job_id, status, storage_bucket,
						       storage_object_key, filename, content_type, size_bytes, error_message,
						       metadata, created_at, updated_at
						FROM object_types
						WHERE object_id = :objectId
						  AND type_name <> 'original'
						  AND status = 'pending'
						ORDER BY created_at ASC, type_name ASC
						""")
				.param("objectId", objectId)
				.query(this::mapObjectType)
				.list();
	}

	public int markUnfinalizedTypesFailedByObjectId(UUID objectId, String errorMessage) {
		return jdbcClient.sql("""
						UPDATE object_types
						SET status = 'failed',
						    storage_object_key = NULL,
						    error_message = :errorMessage,
						    updated_at = NOW()
						WHERE object_id = :objectId
						  AND status NOT IN ('ready', 'failed')
						""")
				.param("objectId", objectId)
				.param("errorMessage", errorMessage)
				.update();
	}

	public List<UUID> claimAndRejectExpiredQuarantinedObjects(Instant cutoff, Instant now, int batchSize) {
		return jdbcClient.sql("""
						WITH expired AS (
							SELECT id
							FROM objects
							WHERE status = 'quarantined'
							  AND upload_expires_at IS NOT NULL
							  AND upload_expires_at < :cutoff
							ORDER BY upload_expires_at ASC
							LIMIT :batchSize
							FOR UPDATE SKIP LOCKED
						)
						UPDATE objects AS o
						SET status = 'rejected',
						    upload_expires_at = NULL,
						    updated_at = :now
						FROM expired
						WHERE o.id = expired.id
						RETURNING o.id
						""")
				.param("cutoff", toOffsetDateTime(cutoff))
				.param("now", toOffsetDateTime(now))
				.param("batchSize", batchSize)
				.query((rs, rowNum) -> rs.getObject("id", UUID.class))
				.list();
	}

	public int markUnfinalizedTypesFailedByObjectIds(List<UUID> objectIds, String errorMessage, Instant now) {
		if (objectIds == null || objectIds.isEmpty()) {
			return 0;
		}
		return jdbcClient.sql("""
						UPDATE object_types
						SET status = 'failed',
						    storage_object_key = NULL,
						    error_message = :errorMessage,
						    updated_at = :now
						WHERE object_id IN (:objectIds)
						  AND status NOT IN ('ready', 'failed')
						""")
				.param("objectIds", objectIds)
				.param("errorMessage", errorMessage)
				.param("now", toOffsetDateTime(now))
				.update();
	}

	private Map<UUID, List<ObjectType>> fetchTypesByObjectIds(List<UUID> objectIds) {
		if (objectIds.isEmpty()) {
			return Map.of();
		}
		List<ObjectType> allTypes = jdbcClient.sql("""
						SELECT id, object_id, type_name, job_id, status, storage_bucket,
						       storage_object_key, filename, content_type, size_bytes, error_message,
						       metadata, created_at, updated_at
						FROM object_types
						WHERE object_id IN (:objectIds)
						ORDER BY created_at ASC, type_name ASC
						""")
				.param("objectIds", objectIds)
				.query(this::mapObjectType)
				.list();

		Map<UUID, List<ObjectType>> grouped = new LinkedHashMap<>();
		for (ObjectType type : allTypes) {
			grouped.computeIfAbsent(type.objectId(), ignored -> new ArrayList<>()).add(type);
		}
		return grouped;
	}

	private ObjectRow mapObjectRow(ResultSet rs, int rowNum) throws SQLException {
		OffsetDateTime uploadExpiresAt = rs.getObject("upload_expires_at", OffsetDateTime.class);
		return new ObjectRow(
				rs.getObject("id", UUID.class),
				rs.getObject("space_id", UUID.class),
				rs.getString("name"),
				rs.getString("original_content_type"),
				ObjectStatus.fromValue(rs.getString("status")),
				fromJson(rs.getString("metadata")),
				uploadExpiresAt == null ? null : uploadExpiresAt.toInstant(),
				rs.getObject("created_at", OffsetDateTime.class).toInstant(),
				rs.getObject("updated_at", OffsetDateTime.class).toInstant()
		);
	}

	private ObjectType mapObjectType(ResultSet rs, int rowNum) throws SQLException {
		Long sizeBytes = rs.getObject("size_bytes", Long.class);
		return new ObjectType(
				rs.getObject("id", UUID.class),
				rs.getObject("object_id", UUID.class),
				rs.getString("type_name"),
				rs.getObject("job_id", UUID.class),
				ConversionStatus.fromValue(rs.getString("status")),
				rs.getString("storage_bucket"),
				rs.getString("storage_object_key"),
				rs.getString("filename"),
				rs.getString("content_type"),
				sizeBytes,
				rs.getString("error_message"),
				fromJson(rs.getString("metadata")),
				rs.getObject("created_at", OffsetDateTime.class).toInstant(),
				rs.getObject("updated_at", OffsetDateTime.class).toInstant()
		);
	}

	private String toJson(Map<String, Object> metadata) {
		return objectMapper.writeValueAsString(metadata == null ? Map.of() : metadata);
	}

	private Map<String, Object> fromJson(String json) {
		if (json == null || json.isBlank()) {
			return Map.of();
		}
		return Collections.unmodifiableMap(objectMapper.readValue(json, MAP_TYPE_REF));
	}

	private static OffsetDateTime toOffsetDateTime(Instant instant) {
		return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
	}

	private record ObjectRow(
			UUID id,
			UUID spaceId,
			String name,
			String originalContentType,
			ObjectStatus status,
			Map<String, Object> metadata,
			Instant uploadExpiresAt,
			Instant createdAt,
			Instant updatedAt
	) {

		CosmObject toDomain(List<ObjectType> types) {
			return new CosmObject(
					id, spaceId, name, originalContentType, status, metadata, createdAt, updatedAt, uploadExpiresAt, types);
		}

	}

}
