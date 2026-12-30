package xyz.walk8243.cosm.ingestion.service;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.pubsub.ConversionResultMessage;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;

@Service
@RequiredArgsConstructor
public class ConversionResultService {

	private static final Logger log = LoggerFactory.getLogger(ConversionResultService.class);

	private final CosmObjectRepository objectRepository;

	@Transactional
	public void applyResult(ConversionResultMessage result) {
		if (result == null || result.jobId() == null || result.status() == null) {
			log.warn("Ignoring malformed conversion result event: {}", result);
			return;
		}

		Optional<ObjectType> existingOpt = objectRepository.findTypeByJobId(result.jobId());
		if (existingOpt.isEmpty()) {
			log.warn("Ignoring conversion result for unknown jobId={}", result.jobId());
			return;
		}

		ObjectType existing = existingOpt.get();
		if (result.objectId() != null && !result.objectId().equals(existing.objectId())) {
			log.warn("Ignoring conversion result for jobId={} due to mismatched objectId (expected={}, actual={})",
					result.jobId(), existing.objectId(), result.objectId());
			return;
		}
		if (result.targetType() != null && !result.targetType().isBlank()
				&& !result.targetType().equals(existing.typeName())) {
			log.warn("Ignoring conversion result for jobId={} due to mismatched targetType (expected={}, actual={})",
					result.jobId(), existing.typeName(), result.targetType());
			return;
		}
		if (existing.status().isTerminal()) {
			log.debug("Skipping already terminal jobId={} (currentStatus={})",
					result.jobId(), existing.status().value());
			return;
		}

		String normalizedStatus = result.status().trim().toLowerCase(java.util.Locale.ROOT);
		switch (normalizedStatus) {
			case "processing" -> {
				int updated = objectRepository.markTypeProcessing(result.jobId());
				if (updated > 0) {
					log.info("Applied processing conversion status for jobId={} (updatedRows={})",
							result.jobId(), updated);
				}
				else {
					log.debug("Skipped non-pending processing conversion status for jobId={} (currentStatus={})",
							result.jobId(), existing.status().value());
				}
			}
			case "ready" -> {
				if (result.outputObjectKey() == null || result.outputObjectKey().isBlank()) {
					log.warn("Ready conversion result missing outputObjectKey for jobId={}, marking failed",
							result.jobId());
					objectRepository.markTypeFailed(result.jobId(), "Conversion result missing outputObjectKey");
					return;
				}
				Map<String, Object> mergedMetadata = new LinkedHashMap<>(existing.metadata());
				if (result.width() != null) {
					mergedMetadata.put("width", result.width());
				}
				if (result.height() != null) {
					mergedMetadata.put("height", result.height());
				}
				int updated = objectRepository.markTypeReady(
						result.jobId(),
						blankToNull(result.outputBucket()),
						result.outputObjectKey().trim(),
						blankToNull(result.outputFilename()),
						blankToNull(result.contentType()),
						result.sizeBytes(),
						mergedMetadata
				);
				log.info("Applied ready conversion result for jobId={} (updatedRows={})", result.jobId(), updated);
			}
			case "failed" -> {
				String errorMessage = (result.errorMessage() == null || result.errorMessage().isBlank())
						? "Conversion failed"
						: result.errorMessage();
				int updated = objectRepository.markTypeFailed(result.jobId(), errorMessage);
				log.info("Applied failed conversion result for jobId={} (updatedRows={})", result.jobId(), updated);
			}
			default -> log.warn("Ignoring conversion result with unsupported status='{}' for jobId={}",
					result.status(), result.jobId());
		}
	}

	private static String blankToNull(String value) {
		return (value == null || value.isBlank()) ? null : value.trim();
	}

}
