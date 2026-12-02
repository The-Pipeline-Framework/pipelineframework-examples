package org.pipelineframework.restaurantapproval.common.dto;

import tools.jackson.databind.annotation.JsonDeserialize;
import tools.jackson.databind.annotation.JsonSerialize;
import java.io.Serializable;
import java.util.UUID;

@JsonSerialize(using = RestaurantDecisionDtoJsonSerializer.class)
@JsonDeserialize(using = RestaurantDecisionDtoJsonDeserializer.class)
public sealed interface RestaurantDecisionDto extends Serializable
    permits RestaurantOrderAcceptedDto, RestaurantOrderDeclinedDto {

  UUID orderId();
}
