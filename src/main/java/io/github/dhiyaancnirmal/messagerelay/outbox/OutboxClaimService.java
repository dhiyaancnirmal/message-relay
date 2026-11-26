package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.time.Instant;
import java.util.List;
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
        List<OutboxEvent> events = outboxRepository.findClaimableForUpdate(
                now,
                staleBefore,
                properties.getOutbox().getBatchSize());
        for (OutboxEvent event : events) {
            event.markProcessing(workerId, now);
        }
        return events;
    }
}
