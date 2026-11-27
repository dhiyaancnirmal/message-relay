package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpoint;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

@Component
public class OutboxDispatcher {

    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);

    private final OutboxClaimService claimService;
    private final WebhookDeliveryService deliveryService;
    private final OutboxEventService outboxEventService;
    private final MessageRelayProperties properties;
    private final String instanceId = UUID.randomUUID().toString();
    private volatile boolean running;
    private ExecutorService executor;
    private final ExecutorService deliveryExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public OutboxDispatcher(
            OutboxClaimService claimService,
            WebhookDeliveryService deliveryService,
            OutboxEventService outboxEventService,
            MessageRelayProperties properties) {
        this.claimService = claimService;
        this.deliveryService = deliveryService;
        this.outboxEventService = outboxEventService;
        this.properties = properties;
        requireClaimToOutlastBatch(properties);
    }

    /**
     * A claimed row stays PROCESSING until its own webhook returns. If the slowest possible batch (every
     * webhook timing out, in waves of {@code delivery-concurrency}) could outlast
     * {@code stale-claim-timeout}, another worker would reclaim rows still waiting or in flight and send
     * them a second time. Startup fails unless the timeout covers that batch twice over.
     */
    static void requireClaimToOutlastBatch(MessageRelayProperties properties) {
        MessageRelayProperties.Outbox outbox = properties.getOutbox();
        if (properties.getMode() == MessageRelayProperties.Mode.NAIVE
                || outbox.getTransport() != MessageRelayProperties.Transport.DATABASE
                || outbox.getWorkers() <= 0) {
            return;
        }
        int concurrency = Math.max(1, outbox.getDeliveryConcurrency());
        int waves = (outbox.getBatchSize() + concurrency - 1) / concurrency;
        Duration slowestBatch = outbox.getRequestTimeout().multipliedBy(waves);
        if (outbox.getStaleClaimTimeout().compareTo(slowestBatch.multipliedBy(2)) < 0) {
            throw new IllegalStateException("message-relay.outbox.stale-claim-timeout (" + outbox.getStaleClaimTimeout()
                    + ") must be at least twice the slowest batch: " + waves + " waves of "
                    + "message-relay.outbox.request-timeout (" + outbox.getRequestTimeout() + ") for batch-size "
                    + outbox.getBatchSize() + " at delivery-concurrency " + concurrency);
        }
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        int workers = properties.getOutbox().getWorkers();
        if (properties.getMode() == MessageRelayProperties.Mode.NAIVE
                || properties.getOutbox().getTransport() != MessageRelayProperties.Transport.DATABASE
                || workers <= 0) {
            return;
        }
        running = true;
        executor = Executors.newFixedThreadPool(workers, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setName("outbox-dispatcher-" + thread.getId());
            thread.setDaemon(true);
            return thread;
        });
        for (int index = 0; index < workers; index++) {
            String workerId = instanceId + "-" + index;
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
                deliverBatch(batch, workerId);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception exception) {
                log.warn("outbox dispatcher iteration failed: {}", exception.getMessage());
                sleepAfterError();
            }
        }
    }

    /**
     * Delivers a claimed batch one event at a time, or with up to {@code delivery-concurrency} webhook
     * calls in flight on virtual threads. The worker claims its next batch only when this one is done.
     *
     * <p>The dispatcher shares the connection pool and CPU with the API, and per-event lookups let
     * request threads crowd delivery out under load. So the batch's endpoints are loaded with one
     * query, and each success is recorded as soon as its webhook returns with one guarded update
     * that doesn't load the row. Recording each success at once, not at the end of the batch, keeps
     * a crash from replaying deliveries that already finished.
     */
    private void deliverBatch(List<OutboxEvent> batch, String workerId) throws InterruptedException {
        Map<UUID, WebhookEndpoint> endpoints = deliveryService.endpointsFor(batch);
        int concurrency = properties.getOutbox().getDeliveryConcurrency();
        if (concurrency <= 1 || batch.size() == 1) {
            batch.forEach(event -> deliverOne(event, endpoints, workerId));
            return;
        }
        Semaphore permits = new Semaphore(concurrency);
        List<Future<?>> deliveries = new ArrayList<>(batch.size());
        for (OutboxEvent event : batch) {
            permits.acquire();
            deliveries.add(deliveryExecutor.submit(() -> {
                try {
                    deliverOne(event, endpoints, workerId);
                } finally {
                    permits.release();
                }
            }));
        }
        for (Future<?> delivery : deliveries) {
            try {
                delivery.get();
            } catch (ExecutionException exception) {
                log.warn("delivery task failed: {}", exception.getMessage());
            }
        }
    }

    private void deliverOne(OutboxEvent event, Map<UUID, WebhookEndpoint> endpoints, String workerId) {
        try {
            if (deliveryService.attempt(event, endpoints.get(event.getEndpointId()))) {
                outboxEventService.markClaimedDelivered(event.getId(), workerId);
            }
        } catch (Exception exception) {
            log.warn("delivery bookkeeping failed for event {}: {}", event.getId(), exception.getMessage());
        }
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
        deliveryExecutor.shutdownNow();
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
