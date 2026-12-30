package xyz.walk8243.cosm.ingestion.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;

@Repository
@RequiredArgsConstructor
public class OutboxEventRepository {

	private static final Comparator<OutboxEvent.Claimed> CLAIMED_ORDER = Comparator
			.comparing(OutboxEvent.Claimed::nextAttemptAt)
			.thenComparing(OutboxEvent.Claimed::createdAt)
			.thenComparing(OutboxEvent.Claimed::id);

	private final JdbcClient jdbcClient;
	private final ObjectMapper objectMapper;

	public void insert(OutboxEvent event) {
		jdbcClient.sql("""
						INSERT INTO outbox_events (
							id, event_type, topic, job_id, payload, attributes, status,
							attempt_count, max_attempts, next_attempt_at, created_at, updated_at
						)
						VALUES (
							:id, :eventType, :topic, :jobId, CAST(:payload AS jsonb), CAST(:attributes AS jsonb), :status,
							:attemptCount, :maxAttempts, :nextAttemptAt, :createdAt, :updatedAt
						)
						""")
				.param("id", event.id())
				.param("eventType", event.eventType())
				.param("topic", event.topic())
				.param("jobId", event.jobId(), Types.OTHER)
				.param("payload", event.payload())
				.param("attributes", toJson(event.attributes()))
				.param("status", event.status().value())
				.param("attemptCount", event.attemptCount())
				.param("maxAttempts", event.maxAttempts())
				.param("nextAttemptAt", toOffsetDateTime(event.nextAttemptAt()))
				.param("createdAt", toOffsetDateTime(event.createdAt()))
				.param("updatedAt", toOffsetDateTime(event.updatedAt()))
				.update();
	}

	public List<OutboxEvent.Claimed> claimBatch(Instant now, Instant leaseUntil, int batchSize) {
		List<OutboxEvent.Claimed> claimed = new ArrayList<>(jdbcClient.sql("""
						WITH candidates AS (
							SELECT id
							FROM outbox_events
							WHERE (status = 'pending' AND next_attempt_at <= :now)
							   OR (status = 'processing' AND locked_until <= :now)
							ORDER BY next_attempt_at ASC, created_at ASC
							LIMIT :batchSize
							FOR UPDATE SKIP LOCKED
						)
						UPDATE outbox_events AS e
						SET status = 'processing',
						    locked_until = :leaseUntil,
						    attempt_count = e.attempt_count + 1,
						    updated_at = :now
						FROM candidates
						WHERE e.id = candidates.id
						RETURNING e.id, e.event_type, e.topic, e.job_id, e.payload::text AS payload,
						          e.attributes::text AS attributes, e.attempt_count, e.max_attempts,
						          e.locked_until, e.last_error, e.next_attempt_at, e.created_at
						""")
				.param("now", toOffsetDateTime(now))
				.param("leaseUntil", toOffsetDateTime(leaseUntil))
				.param("batchSize", batchSize)
				.query(this::mapClaimedRow)
				.list());
		// PostgreSQL UPDATE ... RETURNING does not guarantee output order.
		claimed.sort(CLAIMED_ORDER);
		return claimed;
	}

	public int markPublished(UUID id, int claimedAttemptCount, Instant now) {
		return jdbcClient.sql("""
						UPDATE outbox_events
						SET status = 'published',
						    published_at = :now,
						    locked_until = NULL,
						    last_error = NULL,
						    updated_at = :now
						WHERE id = :id
						  AND status = 'processing'
						  AND attempt_count = :claimedAttemptCount
						""")
				.param("id", id)
				.param("claimedAttemptCount", claimedAttemptCount)
				.param("now", toOffsetDateTime(now))
				.update();
	}

	public int reschedulePending(
			UUID id,
			int claimedAttemptCount,
			Instant nextAttemptAt,
			String errorMessage,
			Instant now
	) {
		return jdbcClient.sql("""
						UPDATE outbox_events
						SET status = 'pending',
						    locked_until = NULL,
						    next_attempt_at = :nextAttemptAt,
						    last_error = :errorMessage,
						    updated_at = :now
						WHERE id = :id
						  AND status = 'processing'
						  AND attempt_count = :claimedAttemptCount
						""")
				.param("id", id)
				.param("claimedAttemptCount", claimedAttemptCount)
				.param("nextAttemptAt", toOffsetDateTime(nextAttemptAt))
				.param("errorMessage", errorMessage)
				.param("now", toOffsetDateTime(now))
				.update();
	}

	public Optional<FailedOutboxRow> markFailed(
			UUID id,
			int claimedAttemptCount,
			String errorMessage,
			Instant now
	) {
		// Return (id, job_id) so callers can distinguish a fenced 0-row update from a matched row with NULL job_id.
		return jdbcClient.sql("""
						UPDATE outbox_events
						SET status = 'failed',
						    locked_until = NULL,
						    last_error = :errorMessage,
						    updated_at = :now
						WHERE id = :id
						  AND status = 'processing'
						  AND attempt_count = :claimedAttemptCount
						RETURNING id, job_id
						""")
				.param("id", id)
				.param("claimedAttemptCount", claimedAttemptCount)
				.param("errorMessage", errorMessage)
				.param("now", toOffsetDateTime(now))
				.query((rs, rowNum) -> new FailedOutboxRow(
						rs.getObject("id", UUID.class),
						rs.getObject("job_id", UUID.class)))
				.optional();
	}

	public int releaseUnattemptedClaim(UUID id, int claimedAttemptCount, Instant now) {
		return jdbcClient.sql("""
						UPDATE outbox_events
						SET status = 'pending',
						    locked_until = NULL,
						    attempt_count = GREATEST(attempt_count - 1, 0),
						    updated_at = :now
						WHERE id = :id
						  AND status = 'processing'
						  AND attempt_count = :claimedAttemptCount
						""")
				.param("id", id)
				.param("claimedAttemptCount", claimedAttemptCount)
				.param("now", toOffsetDateTime(now))
				.update();
	}

	public int deleteExpiredPublished(Instant cutoff, int batchSize) {
		return jdbcClient.sql("""
						WITH expired AS (
							SELECT id
							FROM outbox_events
							WHERE status = 'published'
							  AND published_at < :cutoff
							ORDER BY published_at ASC
							LIMIT :batchSize
							FOR UPDATE SKIP LOCKED
						)
						DELETE FROM outbox_events AS e
						USING expired
						WHERE e.id = expired.id
						""")
				.param("cutoff", toOffsetDateTime(cutoff))
				.param("batchSize", batchSize)
				.update();
	}

	private OutboxEvent.Claimed mapClaimedRow(ResultSet rs, int rowNum) throws SQLException {
		return new OutboxEvent.Claimed(
				rs.getObject("id", UUID.class),
				rs.getString("event_type"),
				rs.getString("topic"),
				rs.getObject("job_id", UUID.class),
				rs.getString("payload"),
				rs.getString("attributes"),
				rs.getInt("attempt_count"),
				rs.getInt("max_attempts"),
				toInstant(rs.getObject("locked_until", OffsetDateTime.class)),
				rs.getString("last_error"),
				toInstant(rs.getObject("next_attempt_at", OffsetDateTime.class)),
				toInstant(rs.getObject("created_at", OffsetDateTime.class))
		);
	}

	private String toJson(Map<String, String> attributes) {
		return objectMapper.writeValueAsString(attributes == null ? Map.of() : attributes);
	}

	private static OffsetDateTime toOffsetDateTime(Instant instant) {
		return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
	}

	private static Instant toInstant(OffsetDateTime value) {
		return value == null ? null : value.toInstant();
	}

	public record FailedOutboxRow(UUID id, UUID jobId) {
	}

}
