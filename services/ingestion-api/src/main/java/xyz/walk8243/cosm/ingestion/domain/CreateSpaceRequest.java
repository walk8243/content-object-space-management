package xyz.walk8243.cosm.ingestion.domain;

import tools.jackson.databind.JsonNode;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;

public record CreateSpaceRequest(
		String slug,
		String name,
		Long maxStorageBytes
) {

	public static CreateSpaceRequest fromJson(JsonNode root) {
		if (root == null || !root.isObject()) {
			throw new BadRequestException("Request body must be a JSON object");
		}

		JsonNode slugNode = root.path("slug");
		if (slugNode.isMissingNode() || slugNode.isNull() || !slugNode.isString()) {
			throw new BadRequestException("slug must be a non-empty string");
		}

		JsonNode nameNode = root.path("name");
		if (nameNode.isMissingNode() || nameNode.isNull() || !nameNode.isString()) {
			throw new BadRequestException("name must be a non-empty string");
		}

		Long maxStorageBytes = null;
		JsonNode quotaNode = root.path("maxStorageBytes");
		if (!quotaNode.isMissingNode() && !quotaNode.isNull()) {
			if (!quotaNode.isIntegralNumber() || !quotaNode.canConvertToLong()) {
				throw new BadRequestException("maxStorageBytes must be an integer or null");
			}
			maxStorageBytes = quotaNode.longValue();
		}

		return new CreateSpaceRequest(slugNode.asString(), nameNode.asString(), maxStorageBytes);
	}

}
