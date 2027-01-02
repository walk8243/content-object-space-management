package xyz.walk8243.cosm.ingestion.domain;

import tools.jackson.databind.JsonNode;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;

public record CreateUploadSessionRequest(
		String filename,
		String contentType,
		Long sizeBytes
) {

	public static CreateUploadSessionRequest fromJson(JsonNode root) {
		if (root == null || !root.isObject()) {
			throw new BadRequestException("Request body must be a JSON object");
		}

		JsonNode filenameNode = root.path("filename");
		if (filenameNode.isMissingNode() || filenameNode.isNull() || !filenameNode.isString()) {
			throw new BadRequestException("filename must be a non-empty string");
		}

		JsonNode contentTypeNode = root.path("contentType");
		if (contentTypeNode.isMissingNode() || contentTypeNode.isNull() || !contentTypeNode.isString()) {
			throw new BadRequestException("contentType must be a non-empty string");
		}

		JsonNode sizeNode = root.path("sizeBytes");
		if (sizeNode.isMissingNode() || sizeNode.isNull() || !sizeNode.isIntegralNumber() || !sizeNode.canConvertToLong()) {
			throw new BadRequestException("sizeBytes must be an integer");
		}

		return new CreateUploadSessionRequest(
				filenameNode.asString(),
				contentTypeNode.asString(),
				sizeNode.longValue()
		);
	}

}
