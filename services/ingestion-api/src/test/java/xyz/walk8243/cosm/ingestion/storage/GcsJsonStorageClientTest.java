package xyz.walk8243.cosm.ingestion.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;

class GcsJsonStorageClientTest {

	@Test
	void uploadsAndDeletesObjectUsingJsonApiWithoutDoubleEncoding() throws IOException {
		AtomicReference<String> capturedMethod = new AtomicReference<>();
		AtomicReference<String> capturedRawUri = new AtomicReference<>();
		AtomicReference<String> capturedContentType = new AtomicReference<>();
		AtomicReference<byte[]> capturedBody = new AtomicReference<>();
		AtomicInteger deleteStatus = new AtomicInteger(204);

		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/upload/storage/v1/b/", exchange -> {
			capturedMethod.set(exchange.getRequestMethod());
			capturedRawUri.set(exchange.getRequestURI().toString());
			capturedContentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
			capturedBody.set(exchange.getRequestBody().readAllBytes());
			byte[] resp = "{\"name\":\"ok\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, resp.length);
			exchange.getResponseBody().write(resp);
			exchange.close();
		});
		server.createContext("/storage/v1/b/", exchange -> {
			capturedMethod.set(exchange.getRequestMethod());
			capturedRawUri.set(exchange.getRequestURI().toString());
			exchange.getRequestBody().readAllBytes();
			int status = deleteStatus.get();
			if (status == 204) {
				exchange.sendResponseHeaders(204, -1);
			}
			else {
				byte[] resp = "{\"error\":\"not found\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
				exchange.getResponseHeaders().add("Content-Type", "application/json");
				exchange.sendResponseHeaders(status, resp.length);
				exchange.getResponseBody().write(resp);
			}
			exchange.close();
		});
		server.start();

		try {
			int port = server.getAddress().getPort();
			CosmProperties properties = new CosmProperties(
					"cosm-local",
					new CosmProperties.StorageProperties("http://127.0.0.1:" + port, "cosm-verified-local"),
					new CosmProperties.UploadProperties(1024),
					new CosmProperties.PubSubProperties("http://127.0.0.1:1", "t", "s", "d",
							new CosmProperties.ResultsPollerProperties(false, 1000, 10),
							new CosmProperties.JobsDlqPollerProperties(false, 2000, 10),
							CosmProperties.OutboxPollerProperties.defaults(),
							CosmProperties.OutboxCleanupProperties.defaults()),
					new CosmProperties.CorsProperties("http://localhost:3000")
			);
			GcsJsonStorageClient client = new GcsJsonStorageClient(properties);
			byte[] payload = new byte[] { 1, 2, 3, 4 };
			String key = "space-1/obj-1/original/job-1/my photo.png";

			client.uploadObject("cosm-verified-local", key, "image/png", payload);

			assertEquals("POST", capturedMethod.get());
			assertEquals(
					"/upload/storage/v1/b/cosm-verified-local/o?uploadType=media&name=space-1%2Fobj-1%2Foriginal%2Fjob-1%2Fmy%20photo.png",
					capturedRawUri.get()
			);
			assertEquals("image/png", capturedContentType.get());
			assertArrayEquals(payload, capturedBody.get());

			client.deleteObject("cosm-verified-local", key);
			assertEquals("DELETE", capturedMethod.get());
			assertEquals(
					"/storage/v1/b/cosm-verified-local/o/space-1%2Fobj-1%2Foriginal%2Fjob-1%2Fmy%20photo.png",
					capturedRawUri.get()
			);

			deleteStatus.set(404);
			assertDoesNotThrow(() -> client.deleteObject("cosm-verified-local", key));
		}
		finally {
			server.stop(0);
		}
	}

}
