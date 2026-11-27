package io.github.dhiyaancnirmal.messagerelay.outbox;

public enum OutboxStatus {
    PENDING,
    PROCESSING,
    /** Handed to SQS; a consumer will deliver it or record a retry. */
    PUBLISHED,
    DELIVERED
}
