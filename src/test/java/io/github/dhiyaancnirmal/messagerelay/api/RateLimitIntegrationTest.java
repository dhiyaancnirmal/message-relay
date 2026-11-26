package io.github.dhiyaancnirmal.messagerelay.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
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
class RateLimitIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    @Autowired
    TestRestTemplate restTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("message-relay.carrier.enabled", () -> "false");
        registry.add("message-relay.outbox.workers", () -> "0");
        registry.add("message-relay.rate-limit.capacity", () -> "1");
        registry.add("message-relay.rate-limit.refill-per-second", () -> "0.1");
    }

    @Test
    void postsBeyondTheAccountTokenBucketReturn429() throws Exception {
        UUID accountId = createAccount();

        ResponseEntity<String> first = postMessage(accountId, "rate-first-" + UUID.randomUUID());
        ResponseEntity<String> second = postMessage(accountId, "rate-second-" + UUID.randomUUID());

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(second.getHeaders().getFirst("Retry-After")).isNotBlank();
    }

    private UUID createAccount() throws Exception {
        ResponseEntity<String> response = postJson("/accounts", "{\"name\":\"rate limit test\"}", null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return UUID.fromString(objectMapper.readTree(response.getBody()).get("id").asText());
    }

    private ResponseEntity<String> postMessage(UUID accountId, String key) {
        return postJson("/messages", """
                {"accountId":"%s","recipient":"+15550001001","body":"hello"}
                """.formatted(accountId), key);
    }

    private ResponseEntity<String> postJson(String path, String body, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return restTemplate.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }
}
