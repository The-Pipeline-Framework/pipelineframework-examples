package org.pipelineframework.restaurantapproval.common.domain;

import tools.jackson.core.JsonGenerator;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.jsontype.TypeSerializer;

public final class RestaurantDecisionJsonSerializer extends ValueSerializer<RestaurantDecision> {

  /** Honors Jackson's caller-owned type envelope at compiled canonical boundaries. */
  @Override
  public void serializeWithType(RestaurantDecision value, JsonGenerator gen, SerializationContext serializers,
      TypeSerializer typeSerializer) {
    var id = typeSerializer.writeTypePrefix(gen, serializers, typeSerializer.typeId(value, JsonToken.START_OBJECT));
    if (value instanceof RestaurantDecision.Accepted variant) {
      var accepted = variant.value();
      gen.writeStringProperty("orderId", accepted.orderId().toString());
      gen.writeStringProperty("decidedAt", accepted.decidedAt().toString());
      gen.writeStringProperty("note", accepted.note());
    } else if (value instanceof RestaurantDecision.Declined variant) {
      var declined = variant.value();
      gen.writeStringProperty("orderId", declined.orderId().toString());
      gen.writeStringProperty("decidedAt", declined.decidedAt().toString());
      gen.writeStringProperty("note", declined.note());
      gen.writeStringProperty("declineReason", declined.declineReason());
    }
    typeSerializer.writeTypeSuffix(gen, serializers, id);
  }

  @Override
  public void serialize(RestaurantDecision value, JsonGenerator gen, SerializationContext serializers) {
    gen.writeStartObject();
    if (value instanceof RestaurantDecision.Accepted variant) {
      var accepted = variant.value();
      gen.writeStringProperty("type", "accepted");
      gen.writeObjectPropertyStart("accepted");
      gen.writeStringProperty("orderId", accepted.orderId().toString());
      gen.writeStringProperty("decidedAt", accepted.decidedAt().toString());
      gen.writeStringProperty("note", accepted.note());
      gen.writeEndObject();
    } else if (value instanceof RestaurantDecision.Declined variant) {
      var declined = variant.value();
      gen.writeStringProperty("type", "declined");
      gen.writeObjectPropertyStart("declined");
      gen.writeStringProperty("orderId", declined.orderId().toString());
      gen.writeStringProperty("decidedAt", declined.decidedAt().toString());
      gen.writeStringProperty("note", declined.note());
      gen.writeStringProperty("declineReason", declined.declineReason());
      gen.writeEndObject();
    } else {
      throw DatabindException.from(gen, "Unsupported RestaurantDecision subtype: " + value.getClass().getName());
    }
    gen.writeEndObject();
  }
}
