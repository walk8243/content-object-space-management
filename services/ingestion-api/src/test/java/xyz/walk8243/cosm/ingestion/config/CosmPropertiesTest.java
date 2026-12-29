package xyz.walk8243.cosm.ingestion.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class CosmPropertiesTest {

	@Test
	void normalizesEmulatorAndProductionBaseUrls() {
		assertEquals("http://localhost:8085", CosmProperties.normalizeBaseUrl("localhost:8085"));
		assertEquals("http://pubsub-emulator:8085", CosmProperties.normalizeBaseUrl("http://pubsub-emulator:8085/"));
		assertEquals("https://storage.googleapis.com", CosmProperties.normalizeBaseUrl("https://storage.googleapis.com///"));
		assertThrows(IllegalArgumentException.class, () -> CosmProperties.normalizeBaseUrl("   "));
	}

}
