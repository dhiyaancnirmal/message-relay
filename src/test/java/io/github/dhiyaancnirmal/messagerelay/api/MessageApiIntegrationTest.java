package io.github.dhiyaancnirmal.messagerelay.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dhiyaancnirmal.messagerelay.outbox.OutboxEventRepository;
import java.util.List;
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
class MessageApiIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    @Autowired
    TestRestTemplate restTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("message-relay.carrier.enabled", () -> "false");
        registry.add("message-relay.outbox.workers", () -> "0");
        registry.add("message-relay.rate-limit.capacity", () -> "10000");
        registry.add("message-relay.rate-limit.refill-per-second", () -> "10000");
    }

    @Test
    void sameIdempotencyKeyAndBodyReturnsOriginalMessageAndOneOutboxEvent() throws Exception {
        UUID accountId = createAccount();
        createEndpoint(accountId);
        String key = "same-body-" + UUID.randomUUID();

        ResponseEntity<String> first = postMessage(accountId, key, "+15550001001", "hello");
        ResponseEntity<String> second = postMessage(accountId, key, "+15550001001", "hello");

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        UUID firstId = UUID.fromString(objectMapper.readTree(first.getBody()).get("id").asText());
        UUID secondId = UUID.fromString(objectMapper.readTree(second.getBody()).get("id").asText());
        assertThat(secondId).isEqualTo(firstId);
        assertThat(outboxEventRepository.findByMessageIdOrderByCreatedAt(firstId))
                .extracting(event -> event.getEventType())
                .isEqualTo(List.of("message.accepted"));
    }

    @Test
    void sameIdempotencyKeyWithDifferentBodyIsRejected() {
        UUID accountId = createAccount();
        String key = "different-body-" + UUID.randomUUID();

        ResponseEntity<String> first = postMessage(accountId, key, "+15550001001", "hello");
        ResponseEntity<String> conflict = postMessage(accountId, key, "+15550001001", "changed");

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    void missingIdempotencyKeyIsRejected() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<String> entity = new HttpEntity<>(
                "{\"accountId\":\"" + UUID.randomUUID() + "\",\"recipient\":\"+15550001001\",\"body\":\"hello\"}",
                headers);

        ResponseEntity<String> response = restTemplate.exchange("/messages", HttpMethod.POST, entity, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    private UUID createAccount() {
        ResponseEntity<String> response = postJson("/accounts", "{\"name\":\"test account\"}");
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        try {
            return UUID.fromString(objectMapper.readTree(response.getBody()).get("id").asText());
        } catch (Exception exception) {
            throw new IllegalStateException(exception);
        }
    }

    private void createEndpoint(UUID accountId) {
        ResponseEntity<String> response = postJson(
                "/accounts/" + accountId + "/webhook-endpoints",
                "{\"url\":\"http://127.0.0.1:9/webhook\",\"secret\":\"1234567890abcdef\"}");
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    private ResponseEntity<String> postMessage(UUID accountId, String key, String recipient, String body) {
        return postJsonWithHeaders("/messages", """
                {"accountId":"%s","recipient":"%s","body":"%s"}
                """.formatted(accountId, recipient, body), key);
    }

    private ResponseEntity<String> postJson(String path, String body) {
        return postJsonWithHeaders(path, body, null);
    }

    private ResponseEntity<String> postJsonWithHeaders(String path, String body, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return restTemplate.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }
}
