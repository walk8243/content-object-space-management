package xyz.walk8243.cosm.ingestion.web;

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
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import xyz.walk8243.cosm.ingestion.domain.CosmObjectResponse;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionRequest;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionResponse;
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
