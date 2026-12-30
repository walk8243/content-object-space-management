package xyz.walk8243.cosm.ingestion.pubsub;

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
			String data
	) {
	}

}
