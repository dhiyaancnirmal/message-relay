package io.github.dhiyaancnirmal.messagerelay.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class OutboxEvent {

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

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 16)
    private OutboxStatus status;

    @Column(nullable = false)
    private int attempts;

    @Column(nullable = false)
    private Instant nextAttemptAt;

    private String claimedBy;

    private Instant claimedAt;

    @Column(nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    private Instant deliveredAt;

    private String lastError;

    protected OutboxEvent() {
    }

    public OutboxEvent(
            UUID id,
            UUID accountId,
            UUID messageId,
            UUID endpointId,
            String eventType,
            String payload,
            Instant now) {
        this.id = id;
        this.accountId = accountId;
        this.messageId = messageId;
        this.endpointId = endpointId;
        this.eventType = eventType;
        this.payload = payload;
        this.status = OutboxStatus.PENDING;
        this.attempts = 0;
        this.nextAttemptAt = now;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public static OutboxEvent pending(
            UUID accountId,
            UUID messageId,
            UUID endpointId,
            String eventType,
            String payload,
            Instant now) {
        return new OutboxEvent(UUID.randomUUID(), accountId, messageId, endpointId, eventType, payload, now);
    }

    public void markProcessing(String workerId, Instant now) {
        this.status = OutboxStatus.PROCESSING;
        this.claimedBy = workerId;
        this.claimedAt = now;
        this.updatedAt = now;
    }

    public void markDelivered(Instant now) {
        this.status = OutboxStatus.DELIVERED;
        this.deliveredAt = now;
        this.claimedBy = null;
        this.claimedAt = null;
        this.lastError = null;
        this.updatedAt = now;
    }

    public void markRetry(int newAttempts, Instant nextAttempt, String error, Instant now) {
        this.status = OutboxStatus.PENDING;
        this.attempts = newAttempts;
        this.nextAttemptAt = nextAttempt;
        this.claimedBy = null;
        this.claimedAt = null;
        this.lastError = error;
        this.updatedAt = now;
    }

    public void defer(Instant nextAttempt, Instant now) {
        this.status = OutboxStatus.PENDING;
        this.nextAttemptAt = nextAttempt;
        this.claimedBy = null;
        this.claimedAt = null;
        this.updatedAt = now;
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

    public OutboxStatus getStatus() {
        return status;
    }

    public int getAttempts() {
        return attempts;
    }

    public Instant getNextAttemptAt() {
        return nextAttemptAt;
    }

    public String getClaimedBy() {
        return claimedBy;
    }

    public Instant getClaimedAt() {
        return claimedAt;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public Instant getDeliveredAt() {
        return deliveredAt;
    }

    public String getLastError() {
        return lastError;
    }
}
