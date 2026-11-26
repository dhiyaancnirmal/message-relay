package io.github.dhiyaancnirmal.messagerelay.carrier;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.message.MessageService;
import io.github.dhiyaancnirmal.messagerelay.message.MessageStatus;
import io.github.dhiyaancnirmal.messagerelay.message.RelayMessage;
import io.github.dhiyaancnirmal.messagerelay.message.RelayMessageRepository;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;

@Component
public class CarrierSimulator {

    private static final Logger log = LoggerFactory.getLogger(CarrierSimulator.class);

    private final RelayMessageRepository messageRepository;
    private final MessageService messageService;
    private final MessageRelayProperties properties;
    private volatile boolean running;
    private Thread thread;

    public CarrierSimulator(
            RelayMessageRepository messageRepository,
            MessageService messageService,
            MessageRelayProperties properties) {
        this.messageRepository = messageRepository;
        this.messageService = messageService;
        this.properties = properties;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!properties.getCarrier().isEnabled()) {
            return;
        }
        running = true;
        thread = new Thread(this::loop, "carrier-simulator");
        thread.setDaemon(true);
        thread.start();
    }

    private void loop() {
        while (running) {
            try {
                List<RelayMessage> due = messageRepository.findByStatusAndCarrierDueAtLessThanEqualOrderByCarrierDueAt(
                        MessageStatus.ACCEPTED,
                        Instant.now(),
                        PageRequest.of(0, properties.getCarrier().getBatchSize()));
                for (RelayMessage message : due) {
                    try {
                        messageService.recordCarrierReceipt(message.getId());
                    } catch (Exception exception) {
                        log.warn("carrier receipt failed for message {}: {}", message.getId(), exception.getMessage());
                    }
                }
                Thread.sleep(properties.getCarrier().getPollDelay().toMillis());
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception exception) {
                log.warn("carrier simulator iteration failed: {}", exception.getMessage());
                sleepAfterError();
            }
        }
    }

    private void sleepAfterError() {
        try {
            Thread.sleep(Math.max(100, properties.getCarrier().getPollDelay().toMillis()));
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
