package io.github.dhiyaancnirmal.messagerelay.outbox.sqs;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEvent;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEventRepository;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxStatus;
import io.github.dhiyaancnirmal.messagerelay.outbox.WebhookDeliveryService;
import jakarta.annotation.PreDestroy;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;

/**
 * Receives outbox event IDs from SQS and delivers each webhook through {@link WebhookDeliveryService},
 * which records success, a database-scheduled retry, or a dead letter. The SQS message is deleted only
 * after that bookkeeping commits; if the process dies first, SQS makes the message visible again and
 * the queue's redrive policy moves repeatedly failing messages to the dead-letter queue.
 */
@Component
@ConditionalOnProperty(prefix = "message-relay.outbox", name = "transport", havingValue = "sqs")
public class SqsWebhookConsumer {

    private static final Logger log = LoggerFactory.getLogger(SqsWebhookConsumer.class);

    private final SqsClient sqs;
    private final OutboxEventRepository outboxRepository;
    private final WebhookDeliveryService deliveryService;
    private final MessageRelayProperties properties;
    private volatile boolean running;
    private ExecutorService executor;

    public SqsWebhookConsumer(
            SqsClient sqs,
            OutboxEventRepository outboxRepository,
            WebhookDeliveryService deliveryService,
            MessageRelayProperties properties) {
        this.sqs = sqs;
        this.outboxRepository = outboxRepository;
        this.deliveryService = deliveryService;
        this.properties = properties;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        int consumers = properties.getOutbox().getSqs().getConsumers();
        if (properties.getMode() == MessageRelayProperties.Mode.NAIVE || consumers <= 0) {
            return;
        }
        running = true;
        executor = Executors.newFixedThreadPool(consumers, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setName("outbox-sqs-consumer-" + thread.getId());
            thread.setDaemon(true);
            return thread;
        });
        for (int index = 0; index < consumers; index++) {
            executor.submit(this::loop);
        }
    }

    private void loop() {
        MessageRelayProperties.Sqs config = properties.getOutbox().getSqs();
        while (running) {
            try {
                var response = sqs.receiveMessage(request -> request
                        .queueUrl(config.getQueueUrl())
                        .maxNumberOfMessages(config.getMaxMessages())
                        .waitTimeSeconds((int) config.getWaitTime().toSeconds())
                        .visibilityTimeout((int) config.getVisibilityTimeout().toSeconds()));
                for (Message message : response.messages()) {
                    if (!running) {
                        return;
                    }
                    handle(message);
                }
            } catch (Exception exception) {
                if (!running) {
                    return;
                }
                log.warn("SQS receive failed: {}", exception.getMessage());
                sleepAfterError();
            }
        }
    }

    private void handle(Message message) {
        try {
            Optional<OutboxEvent> event = parseEventId(message.body()).flatMap(outboxRepository::findById);
            if (event.isPresent() && event.get().getStatus() != OutboxStatus.DELIVERED) {
                deliveryService.deliver(event.get());
            }
            sqs.deleteMessage(request -> request
                    .queueUrl(properties.getOutbox().getSqs().getQueueUrl())
                    .receiptHandle(message.receiptHandle()));
        } catch (Exception exception) {
            log.warn("SQS message {} left for redelivery: {}", message.messageId(), exception.getMessage());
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
        if (executor != null) {
            executor.shutdownNow();
            try {
                executor.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
