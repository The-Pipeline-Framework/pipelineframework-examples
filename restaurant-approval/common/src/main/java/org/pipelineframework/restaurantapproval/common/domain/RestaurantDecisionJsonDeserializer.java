package org.pipelineframework.restaurantapproval.common.domain;

import tools.jackson.core.JsonParser;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;
import java.time.Instant;
import java.util.UUID;

public final class RestaurantDecisionJsonDeserializer extends ValueDeserializer<RestaurantDecision> {

  @Override
  public RestaurantDecision deserialize(JsonParser parser, DeserializationContext context) {
    JsonNode node = context.readTree(parser);
    if (node.has("value") && node.size() == 1) node = node.get("value");
    if (!node.isObject()) throw DatabindException.from(parser, "Decision must be an object");
    boolean accepted = node.hasNonNull("accepted");
    boolean declined = node.hasNonNull("declined");
    if (accepted && declined) throw DatabindException.from(parser, "Decision must contain exactly one variant");
    if (accepted || declined) {
      String selected = accepted ? "accepted" : "declined";
      for (String field : new String[] {"type", "discriminator"}) {
        if (node.hasNonNull(field) && !selected.equals(node.get(field).asString("")))
          throw DatabindException.from(parser, "Decision discriminator conflicts with its payload");
      }
    }
    String type = resolveType(node);
    if ("accepted".equals(type)) {
      JsonNode payload = node.has("accepted") ? node.get("accepted") : node;
      return new RestaurantDecision.Accepted(new RestaurantOrderAccepted(
          uuid(parser, payload, "orderId"),
          instant(parser, payload, "decidedAt"),
          text(payload, "note")));
    }
    if ("declined".equals(type)) {
      JsonNode payload = node.has("declined") ? node.get("declined") : node;
      return new RestaurantDecision.Declined(new RestaurantOrderDeclined(
          uuid(parser, payload, "orderId"),
          instant(parser, payload, "decidedAt"),
          text(payload, "note"),
          text(payload, "declineReason")));
    }
    throw DatabindException.from(parser, "Unsupported RestaurantDecision type: " + type);
  }

  private String resolveType(JsonNode node) {
    String type = node.path("type").asString(null);
    if (type != null && !type.isBlank()) {
      return type;
    }
    if (node.hasNonNull("accepted")) {
      return "accepted";
    }
    if (node.hasNonNull("declined")) {
      return "declined";
    }
    if (node.hasNonNull("declineReason")) {
      return "declined";
    }
    if (node.hasNonNull("orderId") && node.hasNonNull("decidedAt")) {
      return "accepted";
    }
    return null;
  }

  private static UUID uuid(JsonParser parser, JsonNode node, String fieldName) {
    String value = text(node, fieldName);
    if (value == null || value.isBlank()) {
      throw DatabindException.from(parser, "Required field '" + fieldName + "' is missing or empty");
    }
    try {
      return UUID.fromString(value);
    } catch (IllegalArgumentException e) {
      throw DatabindException.from(parser, "Invalid UUID format for field '" + fieldName + "': " + value, e);
    }
  }

  private static Instant instant(JsonParser parser, JsonNode node, String fieldName) {
    String value = text(node, fieldName);
    if (value == null || value.isBlank()) {
      throw DatabindException.from(parser, "Required field '" + fieldName + "' is missing or empty");
    }
    try {
      return Instant.parse(value);
    } catch (Exception e) {
      throw DatabindException.from(parser, "Invalid Instant format for field '" + fieldName + "': " + value, e);
    }
  }

  private static String text(JsonNode node, String fieldName) {
    JsonNode value = node.get(fieldName);
    return value == null || value.isNull() ? null : value.asString("");
  }
}
