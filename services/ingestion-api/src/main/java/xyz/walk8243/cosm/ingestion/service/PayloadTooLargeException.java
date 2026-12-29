package xyz.walk8243.cosm.ingestion.service;

public class PayloadTooLargeException extends RuntimeException {

	public PayloadTooLargeException(String message) {
		super(message);
	}

}
