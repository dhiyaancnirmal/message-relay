package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.webhook.DeliveryOutcome;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpoint;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpointRepository;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookHttpClient;
import java.time.Instant;
import java.util.Optional;
import org.springframework.stereotype.Service;

@Service
public class WebhookDeliveryService {

    private final WebhookEndpointRepository endpointRepository;
    private final WebhookHttpClient httpClient;
    private final OutboxEventService outboxEventService;
    private final CircuitBreakerRegistry circuitBreakers;
    private final MessageRelayProperties properties;

    public WebhookDeliveryService(
            WebhookEndpointRepository endpointRepository,
            WebhookHttpClient httpClient,
            OutboxEventService outboxEventService,
            CircuitBreakerRegistry circuitBreakers,
            MessageRelayProperties properties) {
        this.endpointRepository = endpointRepository;
        this.httpClient = httpClient;
        this.outboxEventService = outboxEventService;
        this.circuitBreakers = circuitBreakers;
        this.properties = properties;
    }

    public void deliver(OutboxEvent event) {
        Optional<WebhookEndpoint> endpoint = endpointRepository.findById(event.getEndpointId());
        if (endpoint.isEmpty() || !endpoint.get().isEnabled()) {
            outboxEventService.recordFailure(event.getId(), "endpoint is missing or disabled");
            return;
        }

        Instant now = Instant.now();
        if (!circuitBreakers.tryPermit(event.getEndpointId(), now)) {
            outboxEventService.defer(event.getId(), circuitBreakers.retryAt(event.getEndpointId(), now));
            return;
        }

        DeliveryOutcome outcome = httpClient.post(
                endpoint.get().getUrl(),
                endpoint.get().getSecret(),
                event.getPayload(),
                event.getId(),
                properties.getOutbox().getRequestTimeout());
        if (outcome.successful()) {
            circuitBreakers.success(event.getEndpointId());
            outboxEventService.markDelivered(event.getId());
        } else {
            circuitBreakers.failure(event.getEndpointId(), Instant.now());
            outboxEventService.recordFailure(event.getId(), outcome.error());
        }
    }
}
