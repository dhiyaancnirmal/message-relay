package io.github.dhiyaancnirmal.messagerelay.outbox.sqs;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEvent;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEventRepository;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxStatus;
import io.github.dhiyaancnirmal.messagerelay.outbox.WebhookDeliveryService;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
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
 * Receives outbox event IDs from SQS and delivers each webhook through {@link WebhookDeliveryService},
 * which records success, a database-scheduled retry, or a dead letter.
 *
 * <p>Pollers only ask SQS for as many messages as there are free delivery slots
 * ({@code max-in-flight}), so a received message starts delivery at once instead of waiting behind
 * the rest of its batch while its visibility timeout runs. The messages of one receive are delivered
 * in parallel on virtual threads and deleted together with one batch call, after their bookkeeping
 * commits. If the process dies first, SQS makes the messages visible again; the queue's redrive
 * policy moves repeatedly undeleted messages to the dead-letter queue, and the relay republishes rows
 * left PUBLISHED past {@code published-stale-timeout}.
 */
@Component
@ConditionalOnProperty(prefix = "message-relay.outbox", name = "transport", havingValue = "sqs")
public class SqsWebhookConsumer {

    private static final Logger log = LoggerFactory.getLogger(SqsWebhookConsumer.class);
    private static final int SQS_MAX_BATCH = 10;
    /** A message must stay invisible well past the slowest delivery attempt (one webhook timeout). */
    private static final int VISIBILITY_TO_REQUEST_TIMEOUT_RATIO = 4;

    private final SqsClient sqs;
    private final OutboxEventRepository outboxRepository;
    private final WebhookDeliveryService deliveryService;
    private final MessageRelayProperties properties;
    private volatile boolean running;
    private ExecutorService pollers;
    private ExecutorService deliveries;
    private Semaphore slots;

    public SqsWebhookConsumer(
            SqsClient sqs,
            OutboxEventRepository outboxRepository,
            WebhookDeliveryService deliveryService,
            MessageRelayProperties properties) {
        this.sqs = sqs;
        this.outboxRepository = outboxRepository;
        this.deliveryService = deliveryService;
        this.properties = properties;
        requireVisibilityAboveDeliveryTime(properties);
    }

    static void requireVisibilityAboveDeliveryTime(MessageRelayProperties properties) {
        Duration visibility = properties.getOutbox().getSqs().getVisibilityTimeout();
        Duration requestTimeout = properties.getOutbox().getRequestTimeout();
        if (visibility.compareTo(requestTimeout.multipliedBy(VISIBILITY_TO_REQUEST_TIMEOUT_RATIO)) < 0) {
            throw new IllegalStateException("message-relay.outbox.sqs.visibility-timeout (" + visibility
                    + ") must be at least " + VISIBILITY_TO_REQUEST_TIMEOUT_RATIO
                    + " times message-relay.outbox.request-timeout (" + requestTimeout + ")");
        }
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        MessageRelayProperties.Sqs config = properties.getOutbox().getSqs();
        int consumers = config.getConsumers();
        if (properties.getMode() == MessageRelayProperties.Mode.NAIVE || consumers <= 0) {
            return;
        }
        running = true;
        slots = new Semaphore(Math.max(1, config.getMaxInFlight()));
        deliveries = Executors.newVirtualThreadPerTaskExecutor();
        pollers = Executors.newFixedThreadPool(consumers, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setName("outbox-sqs-consumer-" + thread.getId());
            thread.setDaemon(true);
            return thread;
        });
        for (int index = 0; index < consumers; index++) {
            pollers.submit(this::poll);
        }
    }

    private void poll() {
        MessageRelayProperties.Sqs config = properties.getOutbox().getSqs();
        int maxMessages = Math.max(1, Math.min(SQS_MAX_BATCH, config.getMaxMessages()));
        while (running) {
            int permits = 0;
            try {
                slots.acquire();
                permits = 1;
                while (permits < maxMessages && slots.tryAcquire()) {
                    permits++;
                }
                int requested = permits;
                List<Message> messages = sqs.receiveMessage(request -> request
                        .queueUrl(config.getQueueUrl())
                        .maxNumberOfMessages(requested)
                        .waitTimeSeconds((int) config.getWaitTime().toSeconds())
                        .visibilityTimeout((int) config.getVisibilityTimeout().toSeconds()))
                        .messages();
                slots.release(permits - messages.size());
                permits = 0;
                if (!messages.isEmpty()) {
                    deliveries.submit(() -> deliverAndDelete(messages));
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                slots.release(permits);
                return;
            } catch (Exception exception) {
                slots.release(permits);
                if (!running) {
                    return;
                }
                log.warn("SQS receive failed: {}", exception.getMessage());
                sleepAfterError();
            }
        }
    }

    private void deliverAndDelete(List<Message> messages) {
        List<Future<Boolean>> outcomes = new ArrayList<>(messages.size());
        for (Message message : messages) {
            outcomes.add(deliveries.submit(() -> {
                try {
                    return deliver(message);
                } finally {
                    slots.release();
                }
            }));
        }
        List<DeleteMessageBatchRequestEntry> deletes = new ArrayList<>(messages.size());
        for (int index = 0; index < messages.size(); index++) {
            if (completed(outcomes.get(index))) {
                Message message = messages.get(index);
                deletes.add(DeleteMessageBatchRequestEntry.builder()
                        .id(Integer.toString(index))
                        .receiptHandle(message.receiptHandle())
                        .build());
            }
        }
        if (deletes.isEmpty()) {
            return;
        }
        try {
            var response = sqs.deleteMessageBatch(request -> request
                    .queueUrl(properties.getOutbox().getSqs().getQueueUrl())
                    .entries(deletes));
            response.failed().forEach(failure -> log.warn(
                    "SQS delete failed for message {}: {} {}", failure.id(), failure.code(), failure.message()));
        } catch (Exception exception) {
            log.warn("SQS batch delete failed; messages will be redelivered: {}", exception.getMessage());
        }
    }

    /** Returns true when the message's outcome is recorded and it can be deleted from SQS. */
    private boolean deliver(Message message) {
        try {
            Optional<OutboxEvent> event = parseEventId(message.body()).flatMap(outboxRepository::findById);
            if (event.isPresent() && event.get().getStatus() != OutboxStatus.DELIVERED) {
                deliveryService.deliver(event.get());
            }
            return true;
        } catch (Exception exception) {
            log.warn("SQS message {} left for redelivery: {}", message.messageId(), exception.getMessage());
            return false;
        }
    }

    private static boolean completed(Future<Boolean> outcome) {
        try {
            return outcome.get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception exception) {
            return false;
        }
    }

    private static Optional<UUID> parseEventId(String body) {
        try {
            return Optional.of(UUID.fromString(body.trim()));
        } catch (IllegalArgumentException exception) {
            log.warn("discarding SQS message with a body that is not an outbox event ID");
            return Optional.empty();
        }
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
        for (ExecutorService executor : new ExecutorService[] {pollers, deliveries}) {
            if (executor == null) {
                continue;
            }
            executor.shutdownNow();
            try {
                executor.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
