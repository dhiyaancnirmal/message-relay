package io.github.dhiyaancnirmal.messagerelay.webhook;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dhiyaancnirmal.messagerelay.message.RelayMessage;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;

@Component
public class WebhookPayloadFactory {

    private final ObjectMapper objectMapper;

    public WebhookPayloadFactory(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String messageEvent(
            UUID eventId,
            UUID endpointId,
            String eventType,
            RelayMessage message,
            Instant createdAt) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("messageId", message.getId().toString());
        data.put("accountId", message.getAccountId().toString());
        data.put("recipient", message.getRecipient());
        data.put("status", message.getStatus().name());

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("id", eventId.toString());
        event.put("type", eventType);
        event.put("createdAt", createdAt.toString());
        event.put("endpointId", endpointId.toString());
        event.put("data", data);
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("unable to serialize webhook event", exception);
        }
    }
}
