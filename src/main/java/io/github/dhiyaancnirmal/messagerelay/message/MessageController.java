package io.github.dhiyaancnirmal.messagerelay.message;

import io.github.dhiyaancnirmal.messagerelay.api.RateLimitExceededException;
import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import io.github.dhiyaancnirmal.messagerelay.ratelimit.TokenBucketRateLimiter;
import io.github.dhiyaancnirmal.messagerelay.webhook.SynchronousWebhookService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class MessageController {

    private final MessageService messageService;
    private final TokenBucketRateLimiter rateLimiter;
    private final SynchronousWebhookService synchronousWebhookService;
    private final MessageRelayProperties properties;

    public MessageController(
            MessageService messageService,
            TokenBucketRateLimiter rateLimiter,
            SynchronousWebhookService synchronousWebhookService,
            MessageRelayProperties properties) {
        this.messageService = messageService;
        this.rateLimiter = rateLimiter;
        this.synchronousWebhookService = synchronousWebhookService;
        this.properties = properties;
    }

    @PostMapping("/messages")
    ResponseEntity<MessageResponse> create(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody CreateMessageRequest request) {
        if (idempotencyKey.isBlank() || idempotencyKey.length() > 255) {
            throw new IllegalArgumentException("Idempotency-Key must be between 1 and 255 characters");
        }
        if (!rateLimiter.tryConsume(request.accountId())) {
            long retryAfterSeconds = Math.max(1, (long) Math.ceil(rateLimiter.retryAfterMillis(request.accountId()) / 1000.0));
            throw new RateLimitExceededException(retryAfterSeconds);
        }

        MessageService.MessageCreationResult result = messageService.create(
                request.accountId(),
                idempotencyKey,
                request.recipient(),
                request.body());
        if (!result.replayed() && properties.getMode() == MessageRelayProperties.Mode.NAIVE) {
            synchronousWebhookService.deliverAccepted(result.message());
        }
        HttpStatus status = result.replayed() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status).body(MessageResponse.from(result.message()));
    }

    @GetMapping("/messages/{messageId}")
    MessageResponse get(@PathVariable UUID messageId) {
        return MessageResponse.from(messageService.get(messageId));
    }

    public record CreateMessageRequest(
            @NotNull UUID accountId,
            @NotBlank @Size(max = 64) String recipient,
            @NotBlank @Size(max = 1600) String body) {
    }

    public record MessageResponse(
            UUID id,
            UUID accountId,
            String recipient,
            String body,
            String status,
            Instant createdAt,
            Instant updatedAt) {
        static MessageResponse from(RelayMessage message) {
            return new MessageResponse(
                    message.getId(),
                    message.getAccountId(),
                    message.getRecipient(),
                    message.getBody(),
                    message.getStatus().name(),
                    message.getCreatedAt(),
                    message.getUpdatedAt());
        }
    }
}
