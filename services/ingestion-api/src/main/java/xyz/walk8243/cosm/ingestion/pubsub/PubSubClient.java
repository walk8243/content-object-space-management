package xyz.walk8243.cosm.ingestion.pubsub;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public interface PubSubClient {

	void publishJson(String topic, Object payload);

	void publishRawJson(String topic, String rawJsonPayload, Map<String, String> attributes);

	List<ReceivedPubSubMessage> pull(String subscription, int maxMessages);

	void acknowledge(String subscription, List<String> ackIds);

	record ReceivedPubSubMessage(
			String ackId,
			String messageId,
			String data,
			Map<String, String> attributes,
			String decodeError
	) {

		public ReceivedPubSubMessage {
			attributes = (attributes == null || attributes.isEmpty())
					? Map.of()
					: Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
		}

		public ReceivedPubSubMessage(String ackId, String messageId, String data) {
			this(ackId, messageId, data, Map.of(), null);
		}

		public ReceivedPubSubMessage(String ackId, String messageId, String data, Map<String, String> attributes) {
			this(ackId, messageId, data, attributes, null);
		}

		public static ReceivedPubSubMessage decodeFailure(
				String ackId,
				String messageId,
				Map<String, String> attributes,
				String decodeError
		) {
			return new ReceivedPubSubMessage(
					ackId,
					messageId,
					null,
					attributes,
					(decodeError == null || decodeError.isBlank()) ? "Failed to decode payload" : decodeError
			);
		}

		public boolean hasDecodeError() {
			return decodeError != null;
		}

	}

}
