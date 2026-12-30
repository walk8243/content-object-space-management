package xyz.walk8243.cosm.ingestion.service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.domain.OutboxStatus;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.repository.OutboxEventRepository;
import xyz.walk8243.cosm.ingestion.repository.OutboxEventRepository.FailedOutboxRow;

@Service
@RequiredArgsConstructor
public class OutboxRelayService {

	private static final Logger log = LoggerFactory.getLogger(OutboxRelayService.class);

	private final OutboxEventRepository outboxEventRepository;
	private final CosmObjectRepository objectRepository;
	private final TransactionTemplate transactionTemplate;

	public List<OutboxEvent.Claimed> claimNextBatch(Instant now, Duration leaseDuration, int batchSize) {
		Instant leaseUntil = now.plus(leaseDuration);
		return transactionTemplate.execute(status ->
				outboxEventRepository.claimBatch(now, leaseUntil, batchSize));
	}

	public boolean finalizePublished(UUID id, int claimedAttemptCount, Instant now) {
		Integer updated = transactionTemplate.execute(status ->
				outboxEventRepository.markPublished(id, claimedAttemptCount, now));
		if (updated == null || updated == 0) {
			log.warn("Skipped outbox published update for id={} attemptCount={} due to fencing mismatch",
					id, claimedAttemptCount);
			return false;
		}
		return true;
	}

	public OutboxStatus finalizeFailure(
			OutboxEvent.Claimed claimed,
			String errorMessage,
			Instant now,
			long initialBackoffMs,
			long maxBackoffMs
	) {
		String safeError = (errorMessage == null || errorMessage.isBlank())
				? "Unknown publish error"
				: errorMessage;

		return transactionTemplate.execute(status -> {
			if (claimed.attemptCount() < claimed.maxAttempts()) {
				long delayMs = calculateBackoffDelayMs(claimed.attemptCount(), initialBackoffMs, maxBackoffMs);
				Instant nextAttemptAt = now.plusMillis(delayMs);
				int updated = outboxEventRepository.reschedulePending(
						claimed.id(),
						claimed.attemptCount(),
						nextAttemptAt,
						safeError,
						now);
				if (updated == 0) {
					log.warn("Skipped outbox retry reschedule for id={} attemptCount={} due to fencing mismatch",
							claimed.id(), claimed.attemptCount());
					return null;
				}
				return OutboxStatus.PENDING;
			}

			Optional<FailedOutboxRow> failedOpt = outboxEventRepository.markFailed(
					claimed.id(),
					claimed.attemptCount(),
					safeError,
					now);
			if (failedOpt.isEmpty()) {
				log.warn("Skipped outbox terminal failure update for id={} attemptCount={} due to fencing mismatch",
						claimed.id(), claimed.attemptCount());
				return null;
			}

			UUID jobId = failedOpt.get().jobId();
			if (jobId != null) {
				int effectiveAttempts = Math.min(claimed.attemptCount(), claimed.maxAttempts());
				int objectTypeUpdated = objectRepository.markTypeFailed(
						jobId,
						"Failed to publish conversion job after " + effectiveAttempts + " attempts: " + safeError);
				if (objectTypeUpdated == 0) {
					log.info("Outbox event id={} marked failed, but object_types jobId={} was already terminal or detached",
							claimed.id(), jobId);
				}
			}
			return OutboxStatus.FAILED;
		});
	}

	public boolean releaseUnattemptedClaim(UUID id, int claimedAttemptCount, Instant now) {
		Integer updated = transactionTemplate.execute(status ->
				outboxEventRepository.releaseUnattemptedClaim(id, claimedAttemptCount, now));
		if (updated == null || updated == 0) {
			log.warn("Skipped outbox claim release for id={} attemptCount={} due to fencing mismatch",
					id, claimedAttemptCount);
			return false;
		}
		return true;
	}

	public int deleteExpiredPublished(Instant cutoff, int batchSize) {
		Integer deleted = transactionTemplate.execute(status ->
				outboxEventRepository.deleteExpiredPublished(cutoff, batchSize));
		return deleted == null ? 0 : deleted;
	}

	public static long calculateBackoffDelayMs(int attemptCount, long initialBackoffMs, long maxBackoffMs) {
		int exponent = Math.min(Math.max(attemptCount - 1, 0), 30);
		long factor = 1L << exponent;
		long rawDelay = (initialBackoffMs > Long.MAX_VALUE / factor) ? maxBackoffMs : initialBackoffMs * factor;
		return Math.min(maxBackoffMs, rawDelay);
	}

}
