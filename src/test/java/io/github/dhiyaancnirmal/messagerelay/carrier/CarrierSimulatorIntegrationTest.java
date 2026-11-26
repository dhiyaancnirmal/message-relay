package io.github.dhiyaancnirmal.messagerelay.carrier;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dhiyaancnirmal.messagerelay.message.MessageStatus;
import io.github.dhiyaancnirmal.messagerelay.message.RelayMessageRepository;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEventRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CarrierSimulatorIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    @Autowired
    TestRestTemplate restTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    RelayMessageRepository messageRepository;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("message-relay.carrier.enabled", () -> "true");
        registry.add("message-relay.carrier.min-delay", () -> "0ms");
        registry.add("message-relay.carrier.max-delay", () -> "0ms");
        registry.add("message-relay.carrier.poll-delay", () -> "10ms");
        registry.add("message-relay.carrier.failure-rate", () -> "0");
        registry.add("message-relay.outbox.workers", () -> "0");
        registry.add("message-relay.rate-limit.capacity", () -> "10000");
    }

    @Test
    void carrierReceiptUpdatesMessageAndEnqueuesDeliveryStatusEvent() throws Exception {
        UUID accountId = createAccount();
        createEndpoint(accountId);
        UUID messageId = postMessage(accountId);

        await(() -> messageRepository.findById(messageId).orElseThrow().getStatus() == MessageStatus.DELIVERED,
                Duration.ofSeconds(3));

        assertThat(outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId))
                .extracting(event -> event.getEventType())
                .containsExactly("message.accepted", "message.delivered");
    }

    private UUID createAccount() {
        ResponseEntity<String> response = postJson("/accounts", "{\"name\":\"carrier test\"}", null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return readId(response.getBody());
    }

    private void createEndpoint(UUID accountId) {
        ResponseEntity<String> response = postJson(
                "/accounts/" + accountId + "/webhook-endpoints",
                "{\"url\":\"http://127.0.0.1:9/webhook\",\"secret\":\"1234567890abcdef\"}",
                null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    private UUID postMessage(UUID accountId) {
        ResponseEntity<String> response = postJson("/messages", """
                {"accountId":"%s","recipient":"+15550001001","body":"hello"}
                """.formatted(accountId), "carrier-" + UUID.randomUUID());
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return readId(response.getBody());
    }

    private ResponseEntity<String> postJson(String path, String body, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return restTemplate.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }

    private UUID readId(String body) {
        try {
            return UUID.fromString(objectMapper.readTree(body).get("id").asText());
        } catch (Exception exception) {
            throw new IllegalStateException(exception);
        }
    }

    private void await(BooleanSupplierWithException condition, Duration timeout) {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (Exception ignored) {
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting");
            }
        }
        throw new AssertionError("condition was not met within " + timeout);
    }

    @FunctionalInterface
    private interface BooleanSupplierWithException {
        boolean getAsBoolean() throws Exception;
    }
}
