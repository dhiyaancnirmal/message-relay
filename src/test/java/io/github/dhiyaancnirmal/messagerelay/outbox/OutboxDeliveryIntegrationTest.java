package io.github.dhiyaancnirmal.messagerelay.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.dhiyaancnirmal.messagerelay.webhook.HmacSigner;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OutboxDeliveryIntegrationTest extends OutboxIntegrationTestSupport {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @Autowired
    DeadLetterEventRepository deadLetterEventRepository;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("message-relay.carrier.enabled", () -> "false");
        registry.add("message-relay.outbox.workers", () -> "1");
        registry.add("message-relay.outbox.batch-size", () -> "5");
        registry.add("message-relay.outbox.delivery-concurrency", () -> "5");
        registry.add("message-relay.outbox.poll-delay", () -> "10ms");
        registry.add("message-relay.outbox.stale-claim-timeout", () -> "2s");
        registry.add("message-relay.outbox.request-timeout", () -> "1s");
        registry.add("message-relay.outbox.max-attempts", () -> "2");
        registry.add("message-relay.outbox.base-backoff", () -> "20ms");
        registry.add("message-relay.outbox.jitter-ratio", () -> "0");
        registry.add("message-relay.rate-limit.capacity", () -> "10000");
    }

    @Test
    void dispatcherDeliversSignedWebhookAndMarksOutboxEventDelivered() throws Exception {
        UUID accountId = createAccount();
        createEndpoint(accountId);
        UUID messageId = postMessage(accountId, "signed-" + UUID.randomUUID());

        await(() -> webhookServer.requests().size() == 1, Duration.ofSeconds(3));

        RecordedRequest request = webhookServer.requests().getFirst();
        JsonNode payload = objectMapper.readTree(request.body());
        assertThat(request.header("X-MessageRelay-Event-Id")).isEqualTo(payload.get("id").asText());
        assertThat(payload.get("type").asText()).isEqualTo("message.accepted");
        String expectedSignature = "v1=" + HmacSigner.sign(
                SECRET,
                request.header("X-MessageRelay-Timestamp") + "." + request.body());
        assertThat(request.header("X-MessageRelay-Signature")).isEqualTo(expectedSignature);
        await(() -> outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).getFirst().getStatus()
                == OutboxStatus.DELIVERED, Duration.ofSeconds(3));
    }

    @Test
    void failedDeliveryRetriesTheSameEventId() throws Exception {
        webhookServer.reset(1, false);
        UUID accountId = createAccount();
        createEndpoint(accountId);
        postMessage(accountId, "retry-" + UUID.randomUUID());

        await(() -> webhookServer.requests().size() == 2, Duration.ofSeconds(3));

        String firstEventId = webhookServer.requests().get(0).header("X-MessageRelay-Event-Id");
        String secondEventId = webhookServer.requests().get(1).header("X-MessageRelay-Event-Id");
        assertThat(secondEventId).isEqualTo(firstEventId);
    }

    @Test
    void exhaustedDeliveryMovesToDeadLetterAndReplayKeepsTheEventId() throws Exception {
        webhookServer.reset(0, true);
        UUID accountId = createAccount();
        createEndpoint(accountId);
        postMessage(accountId, "dead-letter-" + UUID.randomUUID());

        await(() -> webhookServer.requests().size() == 2, Duration.ofSeconds(3));
        String eventId = webhookServer.requests().getFirst().header("X-MessageRelay-Event-Id");
        UUID deadLetterId = UUID.fromString(eventId);
        await(() -> deadLetterEventRepository.findById(deadLetterId).isPresent(), Duration.ofSeconds(3));
        assertThat(deadLetterEventRepository.findById(deadLetterId).orElseThrow().getAttempts()).isEqualTo(2);

        webhookServer.reset(0, false);
        ResponseEntity<String> replay = restTemplate.exchange(
                "/admin/dead-letters/" + deadLetterId + "/replay",
                HttpMethod.POST,
                HttpEntity.EMPTY,
                String.class);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);

        await(() -> webhookServer.requests().size() == 1, Duration.ofSeconds(3));
        assertThat(webhookServer.requests().getFirst().header("X-MessageRelay-Event-Id")).isEqualTo(eventId);
    }

    @Test
    void eachDeliveryIsRecordedWithoutWaitingForTheRestOfItsBatch() {
        // Two endpoints give one message two outbox rows from one transaction, so one batch claims both.
        webhookServer.holdRequests();
        UUID accountId = createAccount();
        createEndpoint(accountId);
        createEndpoint(accountId, webhookServer.heldUrl());
        UUID messageId = postMessage(accountId, "per-event-" + UUID.randomUUID());
        try {
            await(() -> webhookServer.requests().size() == 2, Duration.ofSeconds(3));

            // The held webhook waits well inside the 1 s request timeout; a crash now must not replay the other.
            await(() -> statuses(messageId).contains(OutboxStatus.DELIVERED), Duration.ofMillis(500));
            assertThat(statuses(messageId)).containsExactlyInAnyOrder(OutboxStatus.DELIVERED, OutboxStatus.PROCESSING);
        } finally {
            webhookServer.releaseHeld();
        }
        await(() -> statuses(messageId).equals(List.of(OutboxStatus.DELIVERED, OutboxStatus.DELIVERED)),
                Duration.ofSeconds(3));
    }

    private List<OutboxStatus> statuses(UUID messageId) {
        return outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).stream()
                .map(OutboxEvent::getStatus)
                .toList();
    }

    @Test
    void deliveryConcurrencyDeliversAClaimedBatchInParallel() {
        Duration elapsed = deliverSlowWebhooks(20, Duration.ofMillis(200));

        // One worker delivering 20 webhooks one at a time would need at least 4 s.
        assertThat(elapsed).isLessThan(Duration.ofMillis(2500));
    }
}
