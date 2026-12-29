package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;

public record ApiErrorResponse(
		String error,
		String message,
		Instant timestamp
) {

	public static ApiErrorResponse of(String error, String message) {
		return new ApiErrorResponse(error, message, Instant.now());
	}

}
