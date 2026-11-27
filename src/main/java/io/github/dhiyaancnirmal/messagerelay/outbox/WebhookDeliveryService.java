package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.webhook.DeliveryOutcome;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpoint;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpointRepository;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookHttpClient;
import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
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

    /** Delivers one event and records the outcome, success included. */
    public void deliver(OutboxEvent event) {
        if (attempt(event, endpointRepository.findById(event.getEndpointId()).orElse(null))) {
            outboxEventService.markDelivered(event.getId());
        }
    }

    /** Loads the endpoints of a batch with one query, keyed by ID, for {@link #attempt}. */
    public Map<UUID, WebhookEndpoint> endpointsFor(Collection<OutboxEvent> events) {
        Set<UUID> ids = events.stream().map(OutboxEvent::getEndpointId).collect(Collectors.toSet());
        return endpointRepository.findAllById(ids).stream()
                .collect(Collectors.toMap(WebhookEndpoint::getId, Function.identity()));
    }

    /**
     * Sends one webhook. Records a failure, retry or circuit-breaker deferral itself, and returns true
     * on success, leaving the caller to record the delivery (the dispatcher records it with one
     * update guarded by its claim).
     */
    public boolean attempt(OutboxEvent event, WebhookEndpoint endpoint) {
        if (endpoint == null || !endpoint.isEnabled()) {
            outboxEventService.recordFailure(event.getId(), "endpoint is missing or disabled");
            return false;
        }

        Instant now = Instant.now();
        if (!circuitBreakers.tryPermit(event.getEndpointId(), now)) {
            outboxEventService.defer(event.getId(), circuitBreakers.retryAt(event.getEndpointId(), now));
            return false;
        }

        DeliveryOutcome outcome = httpClient.post(
                endpoint.getUrl(),
                endpoint.getSecret(),
                event.getPayload(),
                event.getId(),
                properties.getOutbox().getRequestTimeout());
        if (outcome.successful()) {
            circuitBreakers.success(event.getEndpointId());
            return true;
        }
        circuitBreakers.failure(event.getEndpointId(), Instant.now());
        outboxEventService.recordFailure(event.getId(), outcome.error());
        return false;
    }
}
