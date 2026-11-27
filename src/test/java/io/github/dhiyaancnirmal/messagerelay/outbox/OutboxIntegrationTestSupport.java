package io.github.dhiyaancnirmal.messagerelay.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/** Shared API calls and a recording webhook receiver for the outbox delivery integration tests. */
abstract class OutboxIntegrationTestSupport {

    static final String SECRET = "test-webhook-secret";

    static TestWebhookServer webhookServer;

    @Autowired
    TestRestTemplate restTemplate;

    @Autowired
    ObjectMapper objectMapper;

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

    UUID createAccount() {
        ResponseEntity<String> response = postJson("/accounts", "{\"name\":\"outbox test\"}", null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return readId(response.getBody());
    }

    void createEndpoint(UUID accountId) {
        createEndpoint(accountId, webhookServer.url());
    }

    void createEndpoint(UUID accountId, String url) {
        ResponseEntity<String> response = postJson(
                "/accounts/" + accountId + "/webhook-endpoints",
                "{\"url\":\"" + url + "\",\"secret\":\"" + SECRET + "\"}",
                null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    UUID postMessage(UUID accountId, String key) {
        ResponseEntity<String> response = postJson("/messages", """
                {"accountId":"%s","recipient":"+15550001001","body":"hello"}
                """.formatted(accountId), key);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return readId(response.getBody());
    }

    ResponseEntity<String> postJson(String path, String body, String idempotencyKey) {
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

    /**
     * Posts {@code messages} messages to a receiver that holds each webhook for {@code delay} and returns
     * how long all of them took to arrive. Sequential delivery needs at least messages x delay.
     */
    Duration deliverSlowWebhooks(int messages, Duration delay) {
        webhookServer.respondAfter(delay);
        UUID accountId = createAccount();
        createEndpoint(accountId);
        Instant started = Instant.now();
        for (int index = 0; index < messages; index++) {
            postMessage(accountId, "slow-" + index + "-" + UUID.randomUUID());
        }
        await(() -> webhookServer.requests().size() >= messages, delay.multipliedBy(messages * 2L));
        return Duration.between(started, Instant.now());
    }

    static void await(BooleanSupplierWithException condition, Duration timeout) {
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
    interface BooleanSupplierWithException {
        boolean getAsBoolean() throws Exception;
    }

    record RecordedRequest(String body, Map<String, String> headers) {
        String header(String name) {
            return headers.get(name.toLowerCase());
        }
    }

    static class TestWebhookServer {
        private final HttpServer server;
        private final CopyOnWriteArrayList<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        private final AtomicInteger failuresBeforeSuccess = new AtomicInteger();
        private final AtomicBoolean alwaysFail = new AtomicBoolean();
        private static final String HELD_PATH = "/held";
        private final AtomicLong responseDelayMillis = new AtomicLong();
        private final AtomicReference<CountDownLatch> held = new AtomicReference<>(new CountDownLatch(0));

        TestWebhookServer() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/webhook", exchange -> {
                byte[] body = exchange.getRequestBody().readAllBytes();
                Map<String, String> headers = new HashMap<>();
                exchange.getRequestHeaders().forEach((name, values) -> headers.put(name.toLowerCase(), String.join(",", values)));
                requests.add(new RecordedRequest(new String(body, StandardCharsets.UTF_8), headers));
                if (exchange.getRequestURI().getPath().endsWith(HELD_PATH)) {
                    awaitRelease(held.get());
                }
                sleep(responseDelayMillis.get());
                int status = responseStatus();
                exchange.sendResponseHeaders(status, -1);
                exchange.close();
            });
            // One virtual thread per request, so concurrent deliveries are not serialized here.
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.start();
        }

        private static void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }

        private static void awaitRelease(CountDownLatch release) {
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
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
            responseDelayMillis.set(0);
            releaseHeld();
        }

        /** Makes requests to {@link #heldUrl()} wait for a response until {@link #releaseHeld()}. */
        void holdRequests() {
            held.set(new CountDownLatch(1));
        }

        void releaseHeld() {
            held.get().countDown();
        }

        String heldUrl() {
            return url() + HELD_PATH;
        }

        void respondAfter(Duration delay) {
            responseDelayMillis.set(delay.toMillis());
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
