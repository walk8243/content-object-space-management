package xyz.walk8243.cosm.ingestion.pubsub;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.config.CosmProperties.OutboxCleanupProperties;
import xyz.walk8243.cosm.ingestion.service.OutboxRelayService;

@Component
@RequiredArgsConstructor
public class OutboxCleanupScheduler {

	private static final Logger log = LoggerFactory.getLogger(OutboxCleanupScheduler.class);

	private final OutboxRelayService relayService;
	private final CosmProperties properties;
	private Clock clock = Clock.systemUTC();

	public OutboxCleanupScheduler withClock(Clock clock) {
		this.clock = clock;
		return this;
	}

	@Scheduled(fixedDelayString = "${cosm.pubsub.outbox-cleanup.fixed-delay-ms:3600000}")
	public void scheduledCleanup() {
		if (!properties.pubsub().outboxCleanup().enabled()) {
			return;
		}
		cleanupOnce();
	}

	public int cleanupOnce() {
		return cleanupOnce(clock.instant());
	}

	public int cleanupOnce(Instant now) {
		OutboxCleanupProperties cfg = properties.pubsub().outboxCleanup();
		Instant cutoff = now.minus(Duration.ofHours(cfg.retentionHours()));
		try {
			int deleted = relayService.deleteExpiredPublished(cutoff, cfg.batchSize());
			if (deleted > 0) {
				log.info("Cleaned up {} published outbox event(s) older than {}", deleted, cutoff);
			}
			return deleted;
		}
		catch (RuntimeException ex) {
			log.warn("Failed to clean up expired published outbox events older than {}", cutoff, ex);
			return 0;
		}
	}

}
