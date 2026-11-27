package io.github.dhiyaancnirmal.messagerelay.outbox.sqs;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxClaimService;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEvent;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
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
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;

/**
 * Claims committed outbox rows and publishes their event IDs to SQS, then marks them PUBLISHED.
 * A crash between the send and the mark leaves the row PROCESSING, so it is claimed again after
 * the stale-claim timeout and published a second time: at-least-once, never lost.
 */
@Component
@ConditionalOnProperty(prefix = "message-relay.outbox", name = "transport", havingValue = "sqs")
public class SqsOutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(SqsOutboxRelay.class);
    private static final int SQS_MAX_BATCH = 10;

    private final OutboxClaimService claimService;
    private final SqsClient sqs;
    private final MessageRelayProperties properties;
    private final String instanceId = UUID.randomUUID().toString();
    private volatile boolean running;
    private ExecutorService executor;

    public SqsOutboxRelay(OutboxClaimService claimService, SqsClient sqs, MessageRelayProperties properties) {
        this.claimService = claimService;
        this.sqs = sqs;
        this.properties = properties;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        int workers = properties.getOutbox().getWorkers();
        if (properties.getMode() == MessageRelayProperties.Mode.NAIVE || workers <= 0) {
            return;
        }
        running = true;
        executor = Executors.newFixedThreadPool(workers, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setName("outbox-sqs-relay-" + thread.getId());
            thread.setDaemon(true);
            return thread;
        });
        for (int index = 0; index < workers; index++) {
            String workerId = instanceId + "-relay-" + index;
            executor.submit(() -> loop(workerId));
        }
    }

    private void loop(String workerId) {
        while (running) {
            try {
                List<OutboxEvent> batch = claimService.claimBatch(workerId);
                if (batch.isEmpty()) {
                    Thread.sleep(properties.getOutbox().getPollDelay().toMillis());
                    continue;
                }
                for (int start = 0; start < batch.size(); start += SQS_MAX_BATCH) {
                    publish(batch.subList(start, Math.min(batch.size(), start + SQS_MAX_BATCH)), workerId);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception exception) {
                log.warn("outbox SQS relay iteration failed: {}", exception.getMessage());
                sleepAfterError();
            }
        }
    }

    private void publish(List<OutboxEvent> events, String workerId) {
        List<SendMessageBatchRequestEntry> entries = events.stream()
                .map(event -> SendMessageBatchRequestEntry.builder()
                        .id(event.getId().toString())
                        .messageBody(event.getId().toString())
                        .build())
                .toList();
        SendMessageBatchResponse response = sqs.sendMessageBatch(request -> request
                .queueUrl(properties.getOutbox().getSqs().getQueueUrl())
                .entries(entries));
        response.failed().forEach(failure -> log.warn(
                "SQS rejected outbox event {}: {} {}", failure.id(), failure.code(), failure.message()));
        List<UUID> published = new ArrayList<>(response.successful().size());
        response.successful().forEach(success -> published.add(UUID.fromString(success.id())));
        claimService.markPublished(published, workerId);
    }

    private void sleepAfterError() {
        try {
            Thread.sleep(Math.max(100, properties.getOutbox().getPollDelay().toMillis()));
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
