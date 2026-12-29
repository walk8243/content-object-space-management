package xyz.walk8243.cosm.ingestion.storage;

public interface StorageClient {

	void uploadObject(String bucket, String objectKey, String contentType, byte[] content);

}
