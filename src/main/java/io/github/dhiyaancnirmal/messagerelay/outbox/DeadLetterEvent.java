package io.github.dhiyaancnirmal.messagerelay.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "dead_letter_events")
public class DeadLetterEvent {

    @Id
    private UUID id;

    @Column(nullable = false)
    private UUID accountId;

    @Column(nullable = false)
    private UUID messageId;

    @Column(nullable = false)
    private UUID endpointId;

    @Column(nullable = false, length = 64)
    private String eventType;

    @Column(nullable = false)
    private String payload;

    @Column(nullable = false)
    private int attempts;

    private String lastError;

    @Column(nullable = false)
    private Instant deadAt;

    private Instant replayedAt;

    protected DeadLetterEvent() {
    }

    public DeadLetterEvent(OutboxEvent event, int attempts, String lastError, Instant deadAt) {
        this.id = event.getId();
        this.accountId = event.getAccountId();
        this.messageId = event.getMessageId();
        this.endpointId = event.getEndpointId();
        this.eventType = event.getEventType();
        this.payload = event.getPayload();
        this.attempts = attempts;
        this.lastError = lastError;
        this.deadAt = deadAt;
    }

    public void markReplayed(Instant now) {
        this.replayedAt = now;
    }

    public UUID getId() {
        return id;
    }

    public UUID getAccountId() {
        return accountId;
    }

    public UUID getMessageId() {
        return messageId;
    }

    public UUID getEndpointId() {
        return endpointId;
    }

    public String getEventType() {
        return eventType;
    }

    public String getPayload() {
        return payload;
    }

    public int getAttempts() {
        return attempts;
    }

    public String getLastError() {
        return lastError;
    }

    public Instant getDeadAt() {
        return deadAt;
    }

    public Instant getReplayedAt() {
        return replayedAt;
    }
}
