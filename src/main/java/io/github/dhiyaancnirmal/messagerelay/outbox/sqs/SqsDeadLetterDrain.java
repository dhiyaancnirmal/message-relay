package io.github.dhiyaancnirmal.messagerelay.outbox.sqs;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxClaimService;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.Message;

/**
 * Empties the SQS dead-letter queue back into the outbox. SQS dead-letters a message after it was
 * received {@code maxReceiveCount} times without a delete, which happens when the process keeps
 * dying mid-delivery. PostgreSQL still holds the event, so the drain returns its row from PUBLISHED
 * to PENDING and the relay publishes it again at once. Delivered or already-retried rows are left
 * alone. Runs when {@code message-relay.outbox.sqs.dead-letter-queue-url} is set.
 */
@Component
@ConditionalOnProperty(prefix = "message-relay.outbox", name = "transport", havingValue = "sqs")
public class SqsDeadLetterDrain {

    private static final Logger log = LoggerFactory.getLogger(SqsDeadLetterDrain.class);
    private static final int SQS_MAX_BATCH = 10;

    private final SqsClient sqs;
    private final OutboxClaimService claimService;
    private final MessageRelayProperties properties;
    private volatile boolean running;
    private Thread thread;

    public SqsDeadLetterDrain(SqsClient sqs, OutboxClaimService claimService, MessageRelayProperties properties) {
        this.sqs = sqs;
        this.claimService = claimService;
        this.properties = properties;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        String queueUrl = properties.getOutbox().getSqs().getDeadLetterQueueUrl();
        if (properties.getMode() == MessageRelayProperties.Mode.NAIVE || queueUrl == null || queueUrl.isBlank()) {
            return;
        }
        running = true;
        thread = Thread.ofPlatform().daemon().name("outbox-sqs-dead-letter-drain").start(() -> loop(queueUrl));
    }

    private void loop(String queueUrl) {
        int waitSeconds = (int) properties.getOutbox().getSqs().getWaitTime().toSeconds();
        while (running) {
            try {
                List<Message> messages = sqs.receiveMessage(request -> request
                        .queueUrl(queueUrl)
                        .maxNumberOfMessages(SQS_MAX_BATCH)
                        .waitTimeSeconds(waitSeconds))
                        .messages();
                if (!messages.isEmpty()) {
                    drain(queueUrl, messages);
                }
            } catch (Exception exception) {
                if (!running) {
                    return;
                }
                log.warn("SQS dead-letter drain failed: {}", exception.getMessage());
                sleepAfterError();
            }
        }
    }

    private void drain(String queueUrl, List<Message> messages) {
        List<DeleteMessageBatchRequestEntry> deletes = new ArrayList<>(messages.size());
        int requeued = 0;
        for (int index = 0; index < messages.size(); index++) {
            Message message = messages.get(index);
            try {
                if (claimService.requeuePublished(UUID.fromString(message.body().trim()))) {
                    requeued++;
                }
            } catch (IllegalArgumentException exception) {
                log.warn("discarding dead-lettered SQS message with a body that is not an outbox event ID");
            }
            deletes.add(DeleteMessageBatchRequestEntry.builder()
                    .id(Integer.toString(index))
                    .receiptHandle(message.receiptHandle())
                    .build());
        }
        sqs.deleteMessageBatch(request -> request.queueUrl(queueUrl).entries(deletes));
        log.info("drained {} dead-lettered SQS messages; {} outbox events requeued for publishing",
                messages.size(), requeued);
    }

    private void sleepAfterError() {
        try {
            Thread.sleep(1000);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
        }
    }
}
