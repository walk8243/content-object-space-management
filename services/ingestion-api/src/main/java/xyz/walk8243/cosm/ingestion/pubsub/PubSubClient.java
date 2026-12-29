package xyz.walk8243.cosm.ingestion.pubsub;

import java.util.List;

public interface PubSubClient {

	void publishJson(String topic, Object payload);

	List<ReceivedPubSubMessage> pull(String subscription, int maxMessages);

	void acknowledge(String subscription, List<String> ackIds);

	record ReceivedPubSubMessage(
			String ackId,
			String messageId,
			String data
	) {
	}

}
