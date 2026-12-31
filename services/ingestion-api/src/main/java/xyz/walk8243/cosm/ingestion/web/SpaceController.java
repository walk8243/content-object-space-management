package xyz.walk8243.cosm.ingestion.web;

import java.net.URI;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import xyz.walk8243.cosm.ingestion.domain.CreateSpaceRequest;
import xyz.walk8243.cosm.ingestion.domain.Space;
import xyz.walk8243.cosm.ingestion.domain.SpaceResponse;
import xyz.walk8243.cosm.ingestion.service.SpaceService;

@RestController
@RequestMapping("/api/v1/spaces")
@RequiredArgsConstructor
public class SpaceController {

	private final SpaceService spaceService;

	@GetMapping
	public List<SpaceResponse> listSpaces() {
		return spaceService.listSpaces().stream()
				.map(SpaceResponse::from)
				.toList();
	}

	@PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
	public ResponseEntity<SpaceResponse> createSpace(@RequestBody(required = false) JsonNode body) {
		CreateSpaceRequest request = CreateSpaceRequest.fromJson(body);
		Space created = spaceService.createSpace(request);
		URI location = URI.create("/api/v1/spaces/" + created.id());
		return ResponseEntity.created(location).body(SpaceResponse.from(created));
	}

}
