package org.pipelineframework.stdio.demo.mapper;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;

import org.pipelineframework.objectpublish.ObjectPayload;
import org.pipelineframework.objectpublish.ObjectPublishMapper;
import org.pipelineframework.stdio.demo.common.domain.GreetingResponse;

/** Renders terminal typed output as a single JSON object for stdout. */
public final class GreetingResponseObjectMapper implements ObjectPublishMapper<GreetingResponse> {
    private static final ObjectMapper JSON = tools.jackson.databind.json.JsonMapper.builder().build();

    @Override
    public String groupKey(GreetingResponse item) {
        return "stdout";
    }

    @Override
    public ObjectPayload render(String groupKey, List<GreetingResponse> items) {
        if (items.size() != 1) {
            throw new IllegalArgumentException("Expected exactly one GreetingResponse, but got " + items.size());
        }
        GreetingResponse response = items.getFirst();
        try {
            return new ObjectPayload(JSON.writeValueAsBytes(Map.of("greetings", response.greetings())), "application/json", Map.of("records", "1"));
        } catch (JacksonException e) {
            throw new IllegalStateException("Unable to serialize greeting response", e);
        }
    }
}
