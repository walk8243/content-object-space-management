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
import xyz.walk8243.cosm.ingestion.config.CosmProperties.ExpiredSessionCleanerProperties;
import xyz.walk8243.cosm.ingestion.service.VirusScanResultService;

@Component
@RequiredArgsConstructor
public class ExpiredUploadSessionCleaner {

	private static final Logger log = LoggerFactory.getLogger(ExpiredUploadSessionCleaner.class);

	private final VirusScanResultService scanResultService;
	private final CosmProperties properties;
	private Clock clock = Clock.systemUTC();

	public ExpiredUploadSessionCleaner withClock(Clock clock) {
		this.clock = clock;
		return this;
	}

	@Scheduled(fixedDelayString = "${cosm.upload.expired-session-cleaner.fixed-delay-ms:60000}")
	public void scheduledCleanup() {
		if (!properties.upload().expiredSessionCleaner().enabled()) {
			return;
		}
		cleanupOnce();
	}

	public int cleanupOnce() {
		return cleanupOnce(clock.instant());
	}

	public int cleanupOnce(Instant now) {
		ExpiredSessionCleanerProperties cfg = properties.upload().expiredSessionCleaner();
		Duration gracePeriod = Duration.ofSeconds(properties.storage().uploadSessionGraceSeconds());
		try {
			return scanResultService.expireQuarantinedSessions(now, gracePeriod, cfg.batchSize());
		}
		catch (RuntimeException ex) {
			log.warn("Failed to expire stale quarantined upload sessions at {}", now, ex);
			return 0;
		}
	}

}
