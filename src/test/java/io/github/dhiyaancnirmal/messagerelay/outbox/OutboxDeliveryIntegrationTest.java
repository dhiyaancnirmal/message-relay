package io.github.dhiyaancnirmal.messagerelay.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.github.dhiyaancnirmal.messagerelay.webhook.HmacSigner;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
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
class OutboxDeliveryIntegrationTest {

    private static final String SECRET = "test-webhook-secret";

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    private static TestWebhookServer webhookServer;

    @Autowired
    TestRestTemplate restTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @Autowired
    DeadLetterEventRepository deadLetterEventRepository;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("message-relay.carrier.enabled", () -> "false");
        registry.add("message-relay.outbox.workers", () -> "1");
        registry.add("message-relay.outbox.batch-size", () -> "5");
        registry.add("message-relay.outbox.poll-delay", () -> "10ms");
        registry.add("message-relay.outbox.stale-claim-timeout", () -> "2s");
        registry.add("message-relay.outbox.request-timeout", () -> "200ms");
        registry.add("message-relay.outbox.max-attempts", () -> "2");
        registry.add("message-relay.outbox.base-backoff", () -> "20ms");
        registry.add("message-relay.outbox.jitter-ratio", () -> "0");
        registry.add("message-relay.rate-limit.capacity", () -> "10000");
    }

    @BeforeAll
    static void startServer() throws IOException {
        webhookServer = new TestWebhookServer();
    }

    @AfterAll
    static void stopServer() {
        webhookServer.stop();
    }

    @BeforeEach
    void resetServer() {
        webhookServer.reset(0, false);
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

    private UUID createAccount() {
        ResponseEntity<String> response = postJson("/accounts", "{\"name\":\"outbox test\"}", null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return readId(response.getBody());
    }

    private void createEndpoint(UUID accountId) {
        ResponseEntity<String> response = postJson(
                "/accounts/" + accountId + "/webhook-endpoints",
                "{\"url\":\"" + webhookServer.url() + "\",\"secret\":\"" + SECRET + "\"}",
                null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    private UUID postMessage(UUID accountId, String key) {
        ResponseEntity<String> response = postJson("/messages", """
                {"accountId":"%s","recipient":"+15550001001","body":"hello"}
                """.formatted(accountId), key);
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

    private record RecordedRequest(String body, java.util.Map<String, String> headers) {
        String header(String name) {
            return headers.get(name.toLowerCase());
        }
    }

    private static class TestWebhookServer {
        private final HttpServer server;
        private final CopyOnWriteArrayList<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        private final AtomicInteger failuresBeforeSuccess = new AtomicInteger();
        private final AtomicBoolean alwaysFail = new AtomicBoolean();

        TestWebhookServer() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/webhook", exchange -> {
                byte[] body = exchange.getRequestBody().readAllBytes();
                java.util.Map<String, String> headers = new java.util.HashMap<>();
                exchange.getRequestHeaders().forEach((name, values) -> headers.put(name.toLowerCase(), String.join(",", values)));
                requests.add(new RecordedRequest(new String(body, StandardCharsets.UTF_8), headers));
                int status = responseStatus();
                exchange.sendResponseHeaders(status, -1);
                exchange.close();
            });
            server.start();
        }

        private int responseStatus() {
            if (alwaysFail.get()) {
                return 500;
            }
            int remaining = failuresBeforeSuccess.get();
            if (remaining > 0) {
                failuresBeforeSuccess.decrementAndGet();
                return 500;
            }
            return 200;
        }

        void reset(int failures, boolean failAlways) {
            requests.clear();
            failuresBeforeSuccess.set(failures);
            alwaysFail.set(failAlways);
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/webhook";
        }

        List<RecordedRequest> requests() {
            return requests;
        }

        void stop() {
            server.stop(0);
        }
    }
}
