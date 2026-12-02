package org.pipelineframework.restaurantapproval.common.dto;

import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueSerializer;

public final class RestaurantDecisionDtoJsonSerializer extends ValueSerializer<RestaurantDecisionDto> {

  @Override
  public void serialize(RestaurantDecisionDto value, JsonGenerator gen, SerializationContext serializers) {
    gen.writeStartObject();
    if (value instanceof RestaurantOrderAcceptedDto accepted) {
      gen.writeStringProperty("type", "accepted");
      gen.writeObjectPropertyStart("accepted");
      gen.writeStringProperty("orderId", accepted.orderId().toString());
      gen.writeStringProperty("decidedAt", accepted.decidedAt().toString());
      gen.writeStringProperty("note", accepted.note());
      gen.writeEndObject();
    } else if (value instanceof RestaurantOrderDeclinedDto declined) {
      gen.writeStringProperty("type", "declined");
      gen.writeObjectPropertyStart("declined");
      gen.writeStringProperty("orderId", declined.orderId().toString());
      gen.writeStringProperty("decidedAt", declined.decidedAt().toString());
      gen.writeStringProperty("note", declined.note());
      gen.writeStringProperty("declineReason", declined.declineReason());
      gen.writeEndObject();
    } else {
      throw DatabindException.from(gen, "Unsupported RestaurantDecisionDto type: " + value.getClass().getName());
    }
    gen.writeEndObject();
  }
}
