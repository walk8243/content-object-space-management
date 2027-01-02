package xyz.walk8243.cosm.ingestion.domain;

import java.util.Arrays;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public enum ObjectStatus {
	QUARANTINED("quarantined"),
	ACTIVE("active"),
	REJECTED("rejected"),
	ARCHIVED("archived"),
	DELETED("deleted");

	private final String value;

	public String value() {
		return value;
	}

	public static ObjectStatus fromValue(String value) {
		return Arrays.stream(values())
				.filter(status -> status.value.equals(value))
				.findFirst()
				.orElseThrow(() -> new IllegalArgumentException("Unknown object status: " + value));
	}

}
