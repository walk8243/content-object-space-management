package xyz.walk8243.cosm.ingestion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
@SpringBootTest(
		webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = {
				"cosm.pubsub.results-poller.enabled=false",
				"cosm.pubsub.jobs-dlq-poller.enabled=false",
				"cosm.pubsub.scan-results-poller.enabled=false",
				"cosm.pubsub.quarantine-dlq-poller.enabled=false",
				"cosm.pubsub.outbox-poller.enabled=false",
				"cosm.pubsub.outbox-cleanup.enabled=false",
				"cosm.upload.expired-session-cleaner.enabled=false"
		}
)
class IngestionApiApplicationTests {

	@Container
	@ServiceConnection
	static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

	@LocalServerPort
	private int port;

	@Test
	void contextLoads() {
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"/actuator/health",
			"/actuator/health/liveness",
			"/actuator/health/readiness"
	})
	void actuatorHealthEndpointsReturnUp(String path) throws IOException, InterruptedException {
		HttpRequest request = HttpRequest.newBuilder()
				.uri(URI.create("http://localhost:" + port + path))
				.GET()
				.build();

		try (HttpClient httpClient = HttpClient.newHttpClient()) {
			HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

			assertEquals(200, response.statusCode(), () -> "Expected 200 OK for " + path);
			assertTrue(
					response.body().contains("\"status\":\"UP\""),
					() -> "Expected status UP for " + path + ", got: " + response.body()
			);
		}
	}

	@Test
	void nonHealthActuatorEndpointIsNotExposed() throws IOException, InterruptedException {
		HttpRequest request = HttpRequest.newBuilder()
				.uri(URI.create("http://localhost:" + port + "/actuator/env"))
				.GET()
				.build();

		try (HttpClient httpClient = HttpClient.newHttpClient()) {
			HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

			assertEquals(404, response.statusCode(), "Expected /actuator/env to not be exposed");
		}
	}

}
