package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpoint;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.Collections;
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
                deliverBatch(batch);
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
     * calls in flight on virtual threads, then records all of its successes with one update. The
     * worker claims its next batch only when this one is done.
     *
     * <p>The endpoints are loaded once per batch and the successes recorded together, because the
     * dispatcher shares the connection pool and CPU with the API: per-event lookups and commits let
     * request threads crowd delivery out under load. A crash before the update leaves the batch to be
     * reclaimed and delivered again, so delivery stays at least once.
     */
    private void deliverBatch(List<OutboxEvent> batch) throws InterruptedException {
        Map<UUID, WebhookEndpoint> endpoints = deliveryService.endpointsFor(batch);
        List<UUID> delivered = Collections.synchronizedList(new ArrayList<>(batch.size()));
        int concurrency = properties.getOutbox().getDeliveryConcurrency();
        if (concurrency <= 1 || batch.size() == 1) {
            batch.forEach(event -> attempt(event, endpoints, delivered));
        } else {
            Semaphore permits = new Semaphore(concurrency);
            List<Future<?>> deliveries = new ArrayList<>(batch.size());
            for (OutboxEvent event : batch) {
                permits.acquire();
                deliveries.add(deliveryExecutor.submit(() -> {
                    try {
                        attempt(event, endpoints, delivered);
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
        try {
            outboxEventService.markDelivered(delivered);
        } catch (Exception exception) {
            log.warn("recording {} deliveries failed; they will be redelivered: {}", delivered.size(), exception.getMessage());
        }
    }

    private void attempt(OutboxEvent event, Map<UUID, WebhookEndpoint> endpoints, List<UUID> delivered) {
        try {
            if (deliveryService.attempt(event, endpoints.get(event.getEndpointId()))) {
                delivered.add(event.getId());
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
