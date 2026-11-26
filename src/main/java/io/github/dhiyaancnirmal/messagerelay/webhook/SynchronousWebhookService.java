package io.github.dhiyaancnirmal.messagerelay.webhook;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.message.RelayMessage;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class SynchronousWebhookService {

    private final WebhookEndpointRepository endpointRepository;
    private final WebhookPayloadFactory payloadFactory;
    private final WebhookHttpClient httpClient;
    private final MessageRelayProperties properties;

    public SynchronousWebhookService(
            WebhookEndpointRepository endpointRepository,
            WebhookPayloadFactory payloadFactory,
            WebhookHttpClient httpClient,
            MessageRelayProperties properties) {
        this.endpointRepository = endpointRepository;
        this.payloadFactory = payloadFactory;
        this.httpClient = httpClient;
        this.properties = properties;
    }

    public void deliverAccepted(RelayMessage message) {
        for (WebhookEndpoint endpoint : endpointRepository.findByAccountIdAndEnabledTrue(message.getAccountId())) {
            UUID eventId = UUID.randomUUID();
            String payload = payloadFactory.messageEvent(
                    eventId,
                    endpoint.getId(),
                    "message.accepted",
                    message,
                    Instant.now());
            httpClient.post(
                    endpoint.getUrl(),
                    endpoint.getSecret(),
                    payload,
                    eventId,
                    properties.getOutbox().getRequestTimeout());
        }
    }
}
