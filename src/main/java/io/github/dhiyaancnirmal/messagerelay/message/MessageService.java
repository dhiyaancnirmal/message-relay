package io.github.dhiyaancnirmal.messagerelay.message;

import io.github.dhiyaancnirmal.messagerelay.account.AccountRepository;
import io.github.dhiyaancnirmal.messagerelay.api.ConflictException;
import io.github.dhiyaancnirmal.messagerelay.api.NotFoundException;
import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEventService;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class MessageService {

    private final RelayMessageRepository messageRepository;
    private final AccountRepository accountRepository;
    private final OutboxEventService outboxEventService;
    private final MessageRelayProperties properties;
    private final TransactionTemplate transactionTemplate;

    public MessageService(
            RelayMessageRepository messageRepository,
            AccountRepository accountRepository,
            OutboxEventService outboxEventService,
            MessageRelayProperties properties,
            PlatformTransactionManager transactionManager) {
        this.messageRepository = messageRepository;
        this.accountRepository = accountRepository;
        this.outboxEventService = outboxEventService;
        this.properties = properties;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    public MessageCreationResult create(
            UUID accountId,
            String idempotencyKey,
            String recipient,
            String body) {
        try {
            return transactionTemplate.execute(status -> createInTransaction(accountId, idempotencyKey, recipient, body));
        } catch (DataIntegrityViolationException exception) {
            return transactionTemplate.execute(status -> resolveIdempotencyRace(accountId, idempotencyKey, recipient, body));
        }
    }

    private MessageCreationResult createInTransaction(
            UUID accountId,
            String idempotencyKey,
            String recipient,
            String body) {
        if (!accountRepository.existsById(accountId)) {
            throw new NotFoundException("account not found");
        }
        String requestHash = requestHash(recipient, body);
        Optional<RelayMessage> existing = messageRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey);
        if (existing.isPresent()) {
            return existingResult(existing.get(), requestHash);
        }

        Instant now = Instant.now();
        RelayMessage message = new RelayMessage(
                accountId,
                idempotencyKey,
                requestHash,
                recipient,
                body,
                carrierDueAt(now),
                now);
        messageRepository.saveAndFlush(message);
        if (properties.getMode() == MessageRelayProperties.Mode.OUTBOX) {
            outboxEventService.enqueueMessageEvent(message, "message.accepted", now);
        }
        return new MessageCreationResult(message, false);
    }

    private MessageCreationResult resolveIdempotencyRace(
            UUID accountId,
            String idempotencyKey,
            String recipient,
            String body) {
        String requestHash = requestHash(recipient, body);
        return messageRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey)
                .map(message -> existingResult(message, requestHash))
                .orElseThrow(() -> new IllegalStateException("idempotent insert failed and no existing message is visible"));
    }

    private MessageCreationResult existingResult(RelayMessage message, String requestHash) {
        if (!message.getRequestHash().equals(requestHash)) {
            throw new ConflictException("Idempotency-Key was already used with a different request body");
        }
        return new MessageCreationResult(message, true);
    }

    @Transactional
    public void recordCarrierReceipt(UUID messageId) {
        RelayMessage message = messageRepository.findById(messageId).orElse(null);
        if (message == null || message.getStatus() != MessageStatus.ACCEPTED) {
            return;
        }
        boolean failed = ThreadLocalRandom.current().nextDouble() < properties.getCarrier().getFailureRate();
        MessageStatus finalStatus = failed ? MessageStatus.FAILED : MessageStatus.DELIVERED;
        message.complete(finalStatus, Instant.now());
        if (properties.getMode() == MessageRelayProperties.Mode.OUTBOX) {
            String eventType = failed ? "message.failed" : "message.delivered";
            outboxEventService.enqueueMessageEvent(message, eventType, Instant.now());
        }
    }

    @Transactional(readOnly = true)
    public RelayMessage get(UUID messageId) {
        return messageRepository.findById(messageId)
                .orElseThrow(() -> new NotFoundException("message not found"));
    }

    private Instant carrierDueAt(Instant now) {
        Duration min = properties.getCarrier().getMinDelay();
        Duration max = properties.getCarrier().getMaxDelay();
        long minMillis = Math.max(0, min.toMillis());
        long maxMillis = Math.max(minMillis, max.toMillis());
        long delay = minMillis == maxMillis
                ? minMillis
                : ThreadLocalRandom.current().nextLong(minMillis, maxMillis + 1);
        return now.plusMillis(delay);
    }

    private String requestHash(String recipient, String body) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest((recipient + "\n" + body).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    public record MessageCreationResult(RelayMessage message, boolean replayed) {
    }
}
