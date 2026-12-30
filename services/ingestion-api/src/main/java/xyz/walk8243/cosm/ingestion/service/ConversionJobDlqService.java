package xyz.walk8243.cosm.ingestion.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;

@Service
@RequiredArgsConstructor
public class ConversionJobDlqService {

	static final String DEFAULT_DLQ_ERROR_MESSAGE =
			"Conversion job moved to Cloud Pub/Sub DLQ after exceeding max delivery attempts";

	private static final Logger log = LoggerFactory.getLogger(ConversionJobDlqService.class);

	private final CosmObjectRepository objectRepository;

	@Transactional
	public int markDlqJobFailed(UUID jobId, String errorMessage, String messageId) {
		String normalizedReason = (errorMessage == null || errorMessage.isBlank())
				? DEFAULT_DLQ_ERROR_MESSAGE
				: errorMessage.trim();
		int updated = objectRepository.markTypeFailed(jobId, normalizedReason);
		if (updated > 0) {
			log.warn("Marked conversion jobId={} as failed from DLQ messageId={} (reason={})",
					jobId, messageId, normalizedReason);
		}
		else {
			log.info("Ignored DLQ messageId={} for already terminal or unknown jobId={}", messageId, jobId);
		}
		return updated;
	}

}
