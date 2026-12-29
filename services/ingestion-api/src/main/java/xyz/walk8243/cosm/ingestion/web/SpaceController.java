package xyz.walk8243.cosm.ingestion.web;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import xyz.walk8243.cosm.ingestion.domain.SpaceResponse;
import xyz.walk8243.cosm.ingestion.repository.SpaceRepository;

@RestController
@RequestMapping("/api/v1/spaces")
public class SpaceController {

	private final SpaceRepository spaceRepository;

	public SpaceController(SpaceRepository spaceRepository) {
		this.spaceRepository = spaceRepository;
	}

	@GetMapping
	public List<SpaceResponse> listSpaces() {
		return spaceRepository.findAll().stream()
				.map(SpaceResponse::from)
				.toList();
	}

}
