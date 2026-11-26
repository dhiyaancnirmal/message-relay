package io.github.dhiyaancnirmal.messagerelay.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class AdminController {

    private final OutboxEventService outboxEventService;

    public AdminController(OutboxEventService outboxEventService) {
        this.outboxEventService = outboxEventService;
    }

    @GetMapping("/admin/outbox-stats")
    OutboxEventService.OutboxStats stats() {
        return outboxEventService.stats();
    }

    @GetMapping("/admin/dead-letters")
    List<DeadLetterResponse> deadLetters() {
        return outboxEventService.deadLetters().stream().map(DeadLetterResponse::from).toList();
    }

    @PostMapping("/admin/dead-letters/{deadLetterId}/replay")
    DeadLetterResponse replay(@PathVariable UUID deadLetterId) {
        return DeadLetterResponse.from(outboxEventService.replayDeadLetter(deadLetterId));
    }

    public record DeadLetterResponse(
            UUID id,
            UUID accountId,
            UUID messageId,
            UUID endpointId,
            String eventType,
            int attempts,
            String lastError,
            Instant deadAt,
            Instant replayedAt) {
        static DeadLetterResponse from(DeadLetterEvent deadLetter) {
            return new DeadLetterResponse(
                    deadLetter.getId(),
                    deadLetter.getAccountId(),
                    deadLetter.getMessageId(),
                    deadLetter.getEndpointId(),
                    deadLetter.getEventType(),
                    deadLetter.getAttempts(),
                    deadLetter.getLastError(),
                    deadLetter.getDeadAt(),
                    deadLetter.getReplayedAt());
        }
    }
}
