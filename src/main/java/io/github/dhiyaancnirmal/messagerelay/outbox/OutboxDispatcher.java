package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import jakarta.annotation.PreDestroy;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
                for (OutboxEvent event : batch) {
                    deliverOne(event);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception exception) {
                log.warn("outbox dispatcher iteration failed: {}", exception.getMessage());
                sleepAfterError();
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
