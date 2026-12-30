package xyz.walk8243.cosm.ingestion.domain;

import java.util.Arrays;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public enum OutboxStatus {
	PENDING("pending"),
	PROCESSING("processing"),
	PUBLISHED("published"),
	FAILED("failed");

	private final String value;

	public String value() {
		return value;
	}

	public static OutboxStatus fromValue(String value) {
		return Arrays.stream(values())
				.filter(status -> status.value.equals(value))
				.findFirst()
				.orElseThrow(() -> new IllegalArgumentException("Unknown outbox status: " + value));
	}

}
