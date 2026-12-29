package xyz.walk8243.cosm.ingestion.web;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.multipart.MultipartException;
import org.springframework.web.multipart.support.MissingServletRequestPartException;
import xyz.walk8243.cosm.ingestion.domain.ApiErrorResponse;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.ConversionJobPublishException;
import xyz.walk8243.cosm.ingestion.exception.PayloadTooLargeException;
import xyz.walk8243.cosm.ingestion.exception.ResourceNotFoundException;
import xyz.walk8243.cosm.ingestion.exception.StorageUploadException;
import xyz.walk8243.cosm.ingestion.exception.UnsupportedMediaFormatException;

@RestControllerAdvice
public class ApiExceptionHandler {

	@ExceptionHandler(BadRequestException.class)
	public ResponseEntity<ApiErrorResponse> handleBadRequest(BadRequestException ex) {
		return ResponseEntity.status(HttpStatus.BAD_REQUEST)
				.body(ApiErrorResponse.of("bad_request", ex.getMessage()));
	}

	@ExceptionHandler({MissingServletRequestPartException.class, MultipartException.class})
	public ResponseEntity<ApiErrorResponse> handleMultipartError(Exception ex) {
		return ResponseEntity.status(HttpStatus.BAD_REQUEST)
				.body(ApiErrorResponse.of("bad_request", "Invalid multipart upload request"));
	}

	@ExceptionHandler(MethodArgumentTypeMismatchException.class)
	public ResponseEntity<ApiErrorResponse> handleTypeMismatch(MethodArgumentTypeMismatchException ex) {
		return ResponseEntity.status(HttpStatus.BAD_REQUEST)
				.body(ApiErrorResponse.of("bad_request", "Invalid parameter: " + ex.getName()));
	}

	@ExceptionHandler(ResourceNotFoundException.class)
	public ResponseEntity<ApiErrorResponse> handleNotFound(ResourceNotFoundException ex) {
		return ResponseEntity.status(HttpStatus.NOT_FOUND)
				.body(ApiErrorResponse.of("not_found", ex.getMessage()));
	}

	@ExceptionHandler({PayloadTooLargeException.class, MaxUploadSizeExceededException.class})
	public ResponseEntity<ApiErrorResponse> handlePayloadTooLarge(Exception ex) {
		return ResponseEntity.status(HttpStatus.valueOf(413))
				.body(ApiErrorResponse.of("payload_too_large", "Uploaded file exceeds maximum allowed size"));
	}

	@ExceptionHandler(UnsupportedMediaFormatException.class)
	public ResponseEntity<ApiErrorResponse> handleUnsupportedMedia(UnsupportedMediaFormatException ex) {
		return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE)
				.body(ApiErrorResponse.of("unsupported_media_type", ex.getMessage()));
	}

	@ExceptionHandler(StorageUploadException.class)
	public ResponseEntity<ApiErrorResponse> handleStorageUploadFailure(StorageUploadException ex) {
		return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
				.body(ApiErrorResponse.of("storage_upload_failed", ex.getMessage()));
	}

	@ExceptionHandler(ConversionJobPublishException.class)
	public ResponseEntity<ApiErrorResponse> handlePublishFailure(ConversionJobPublishException ex) {
		return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
				.body(ApiErrorResponse.of("conversion_publish_failed", ex.getMessage()));
	}

}
