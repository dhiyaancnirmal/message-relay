package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.api.ConflictException;
import io.github.dhiyaancnirmal.messagerelay.api.NotFoundException;
import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.message.RelayMessage;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpoint;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpointRepository;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookPayloadFactory;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxEventService {

    private final OutboxEventRepository outboxRepository;
    private final DeadLetterEventRepository deadLetterRepository;
    private final WebhookEndpointRepository endpointRepository;
    private final WebhookPayloadFactory payloadFactory;
    private final MessageRelayProperties properties;

    public OutboxEventService(
            OutboxEventRepository outboxRepository,
            DeadLetterEventRepository deadLetterRepository,
            WebhookEndpointRepository endpointRepository,
            WebhookPayloadFactory payloadFactory,
            MessageRelayProperties properties) {
        this.outboxRepository = outboxRepository;
        this.deadLetterRepository = deadLetterRepository;
        this.endpointRepository = endpointRepository;
        this.payloadFactory = payloadFactory;
        this.properties = properties;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueueMessageEvent(RelayMessage message, String eventType, Instant now) {
        List<WebhookEndpoint> endpoints = endpointRepository.findByAccountIdAndEnabledTrue(message.getAccountId());
        List<OutboxEvent> events = new ArrayList<>(endpoints.size());
        for (WebhookEndpoint endpoint : endpoints) {
            UUID eventId = UUID.randomUUID();
            String payload = payloadFactory.messageEvent(eventId, endpoint.getId(), eventType, message, now);
            events.add(new OutboxEvent(
                    eventId,
                    message.getAccountId(),
                    message.getId(),
                    endpoint.getId(),
                    eventType,
                    payload,
                    now));
        }
        outboxRepository.saveAll(events);
    }

    @Transactional
    public void markDelivered(UUID eventId) {
        outboxRepository.findById(eventId).ifPresent(event -> event.markDelivered(Instant.now()));
    }

    @Transactional
    public void markDelivered(Collection<UUID> eventIds) {
        if (!eventIds.isEmpty()) {
            outboxRepository.markDelivered(eventIds, Instant.now());
        }
    }

    @Transactional
    public void recordFailure(UUID eventId, String error) {
        Instant now = Instant.now();
        outboxRepository.findById(eventId).ifPresent(event -> {
            int attempts = event.getAttempts() + 1;
            if (attempts >= properties.getOutbox().getMaxAttempts()) {
                deadLetterRepository.save(new DeadLetterEvent(event, attempts, error, now));
                outboxRepository.delete(event);
            } else {
                event.markRetry(attempts, nextAttempt(attempts, now), error, now);
            }
        });
    }

    @Transactional
    public void defer(UUID eventId, Instant nextAttempt) {
        outboxRepository.findById(eventId).ifPresent(event -> event.defer(nextAttempt, Instant.now()));
    }

    @Transactional(readOnly = true)
    public List<DeadLetterEvent> deadLetters() {
        return deadLetterRepository.findAll();
    }

    @Transactional
    public DeadLetterEvent replayDeadLetter(UUID deadLetterId) {
        DeadLetterEvent deadLetter = deadLetterRepository.findById(deadLetterId)
                .orElseThrow(() -> new NotFoundException("dead letter not found"));
        if (outboxRepository.existsById(deadLetterId)) {
            throw new ConflictException("dead letter is already replaying");
        }
        Instant now = Instant.now();
        outboxRepository.save(new OutboxEvent(
                deadLetter.getId(),
                deadLetter.getAccountId(),
                deadLetter.getMessageId(),
                deadLetter.getEndpointId(),
                deadLetter.getEventType(),
                deadLetter.getPayload(),
                now));
        deadLetter.markReplayed(now);
        return deadLetter;
    }

    @Transactional(readOnly = true)
    public OutboxStats stats() {
        long pending = outboxRepository.countByStatus(OutboxStatus.PENDING);
        long processing = outboxRepository.countByStatus(OutboxStatus.PROCESSING);
        long published = outboxRepository.countByStatus(OutboxStatus.PUBLISHED);
        long delivered = outboxRepository.countByStatus(OutboxStatus.DELIVERED);
        long dead = deadLetterRepository.count();
        return new OutboxStats(pending, processing, published, delivered, dead);
    }

    private Instant nextAttempt(int attempts, Instant now) {
        MessageRelayProperties.Outbox config = properties.getOutbox();
        long baseMillis = Math.max(1, config.getBaseBackoff().toMillis());
        long maxMillis = Math.max(baseMillis, config.getMaxBackoff().toMillis());
        int shift = Math.min(Math.max(0, attempts - 1), 20);
        long exponential = baseMillis;
        for (int index = 0; index < shift && exponential < maxMillis; index++) {
            exponential = Math.min(maxMillis, exponential * 2);
        }
        double jitter = Math.max(0, config.getJitterRatio());
        double multiplier = jitter == 0
                ? 1.0
                : 1.0 + ThreadLocalRandom.current().nextDouble(-jitter, jitter);
        long delay = Math.max(1, Math.round(exponential * multiplier));
        return now.plusMillis(delay);
    }

    public record OutboxStats(long pending, long processing, long published, long delivered, long dead) {
    }
}
