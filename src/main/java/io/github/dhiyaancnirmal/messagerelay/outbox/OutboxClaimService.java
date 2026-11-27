package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxClaimService {

    private final OutboxEventRepository outboxRepository;
    private final MessageRelayProperties properties;

    public OutboxClaimService(OutboxEventRepository outboxRepository, MessageRelayProperties properties) {
        this.outboxRepository = outboxRepository;
        this.properties = properties;
    }

    @Transactional
    public List<OutboxEvent> claimBatch(String workerId) {
        Instant now = Instant.now();
        Instant staleBefore = now.minus(properties.getOutbox().getStaleClaimTimeout());
        Instant publishedStaleBefore = now.minus(properties.getOutbox().getSqs().getPublishedStaleTimeout());
        List<OutboxEvent> events = outboxRepository.findClaimableForUpdate(
                now,
                staleBefore,
                publishedStaleBefore,
                properties.getOutbox().getBatchSize());
        for (OutboxEvent event : events) {
            event.markProcessing(workerId, now);
        }
        return events;
    }

    @Transactional
    public boolean requeuePublished(UUID eventId) {
        return outboxRepository.requeuePublished(eventId, Instant.now()) == 1;
    }

    @Transactional
    public int markPublished(Collection<UUID> eventIds, String workerId) {
        if (eventIds.isEmpty()) {
            return 0;
        }
        return outboxRepository.markPublished(eventIds, workerId, Instant.now());
    }
}
