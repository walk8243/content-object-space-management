package xyz.walk8243.cosm.ingestion.web;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import tools.jackson.databind.JsonNode;
import xyz.walk8243.cosm.ingestion.domain.CosmObject;
import xyz.walk8243.cosm.ingestion.domain.CosmObjectResponse;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionRequest;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionResponse;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.PayloadTooLargeException;
import xyz.walk8243.cosm.ingestion.service.ObjectIngestionService;

@RestController
@RequestMapping("/api/v1/spaces/{spaceId}/objects")
@RequiredArgsConstructor
public class CosmObjectController {

	private final ObjectIngestionService ingestionService;

	@PostMapping(path = "/upload-sessions", consumes = MediaType.APPLICATION_JSON_VALUE)
	public ResponseEntity<CreateUploadSessionResponse> createUploadSession(
			@PathVariable UUID spaceId,
			@RequestBody(required = false) JsonNode body
	) {
		CreateUploadSessionRequest request = CreateUploadSessionRequest.fromJson(body);
		CreateUploadSessionResponse created = ingestionService.createUploadSession(spaceId, request);
		URI location = URI.create("/api/v1/spaces/" + spaceId + "/objects/" + created.objectId());
		return ResponseEntity.created(location).body(created);
	}

	@PostMapping(consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
	public ResponseEntity<CosmObjectResponse> uploadObject(
			@PathVariable UUID spaceId,
			@RequestPart(value = "file", required = false) MultipartFile file
	) throws IOException {
		if (file == null || file.isEmpty()) {
			throw new BadRequestException("Multipart 'file' part must be provided and non-empty");
		}
		long maxSizeBytes = ingestionService.maxUploadSizeBytes();
		if (file.getSize() > maxSizeBytes) {
			throw new PayloadTooLargeException(
					"Uploaded file exceeds maximum allowed size of " + maxSizeBytes + " bytes");
		}
		CosmObject created = ingestionService.uploadImage(spaceId, file.getOriginalFilename(), file.getBytes());
		URI location = URI.create("/api/v1/spaces/" + spaceId + "/objects/" + created.id());
		return ResponseEntity.created(location).body(CosmObjectResponse.from(created));
	}

	@GetMapping
	public List<CosmObjectResponse> listObjects(@PathVariable UUID spaceId) {
		return ingestionService.listObjects(spaceId).stream()
				.map(CosmObjectResponse::from)
				.toList();
	}

	@GetMapping("/{objectId}")
	public CosmObjectResponse getObject(@PathVariable UUID spaceId, @PathVariable UUID objectId) {
		return CosmObjectResponse.from(ingestionService.getObject(spaceId, objectId));
	}

}
