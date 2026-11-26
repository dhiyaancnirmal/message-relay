package io.github.dhiyaancnirmal.messagerelay.message;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "messages")
public class RelayMessage {

    @Id
    private UUID id;

    @Column(nullable = false)
    private UUID accountId;

    @Column(nullable = false)
    private String idempotencyKey;

    @Column(nullable = false, length = 64)
    private String requestHash;

    @Column(nullable = false)
    private String recipient;

    @Column(nullable = false)
    private String body;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private MessageStatus status;

    @Column(nullable = false)
    private Instant carrierDueAt;

    @Column(nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    protected RelayMessage() {
    }

    public RelayMessage(
            UUID accountId,
            String idempotencyKey,
            String requestHash,
            String recipient,
            String body,
            Instant carrierDueAt,
            Instant now) {
        this.id = UUID.randomUUID();
        this.accountId = accountId;
        this.idempotencyKey = idempotencyKey;
        this.requestHash = requestHash;
        this.recipient = recipient;
        this.body = body;
        this.status = MessageStatus.ACCEPTED;
        this.carrierDueAt = carrierDueAt;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public void complete(MessageStatus finalStatus, Instant now) {
        if (finalStatus != MessageStatus.DELIVERED && finalStatus != MessageStatus.FAILED) {
            throw new IllegalArgumentException("finalStatus must be DELIVERED or FAILED");
        }
        this.status = finalStatus;
        this.updatedAt = now;
    }

    public UUID getId() {
        return id;
    }

    public UUID getAccountId() {
        return accountId;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getRequestHash() {
        return requestHash;
    }

    public String getRecipient() {
        return recipient;
    }

    public String getBody() {
        return body;
    }

    public MessageStatus getStatus() {
        return status;
    }

    public Instant getCarrierDueAt() {
        return carrierDueAt;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
