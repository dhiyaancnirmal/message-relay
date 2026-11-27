package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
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
    private final MessageRelayProperties properties;
    private final String instanceId = UUID.randomUUID().toString();
    private volatile boolean running;
    private ExecutorService executor;
    private final ExecutorService deliveryExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public OutboxDispatcher(
            OutboxClaimService claimService,
            WebhookDeliveryService deliveryService,
            MessageRelayProperties properties) {
        this.claimService = claimService;
        this.deliveryService = deliveryService;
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
     * calls in flight on virtual threads. The worker claims its next batch only when this one is done.
     */
    private void deliverBatch(List<OutboxEvent> batch) throws InterruptedException {
        int concurrency = properties.getOutbox().getDeliveryConcurrency();
        if (concurrency <= 1 || batch.size() == 1) {
            batch.forEach(this::deliverOne);
            return;
        }
        Semaphore permits = new Semaphore(concurrency);
        List<Future<?>> deliveries = new ArrayList<>(batch.size());
        for (OutboxEvent event : batch) {
            permits.acquire();
            deliveries.add(deliveryExecutor.submit(() -> {
                try {
                    deliverOne(event);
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

    private void deliverOne(OutboxEvent event) {
        try {
            deliveryService.deliver(event);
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
