package xyz.walk8243.cosm.ingestion.domain;

import java.util.Arrays;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public enum ConversionStatus {
	PENDING("pending"),
	PROCESSING("processing"),
	READY("ready"),
	FAILED("failed");

	private final String value;

	public String value() {
		return value;
	}

	public boolean isTerminal() {
		return this == READY || this == FAILED;
	}

	public static ConversionStatus fromValue(String value) {
		return Arrays.stream(values())
				.filter(status -> status.value.equals(value))
				.findFirst()
				.orElseThrow(() -> new IllegalArgumentException("Unknown conversion status: " + value));
	}

}
