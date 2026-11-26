package io.github.dhiyaancnirmal.messagerelay.webhook;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Component;

@Component
public class WebhookHttpClient {

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(300))
            .build();

    public DeliveryOutcome post(
            String url,
            String secret,
            String payload,
            UUID eventId,
            Duration requestTimeout) {
        try {
            String timestamp = Long.toString(Instant.now().getEpochSecond());
            String signature = HmacSigner.sign(secret, timestamp + "." + payload);
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(requestTimeout)
                    .header("Content-Type", "application/json")
                    .header("User-Agent", "message-relay/0.1")
                    .header("X-MessageRelay-Event-Id", eventId.toString())
                    .header("X-MessageRelay-Timestamp", timestamp)
                    .header("X-MessageRelay-Signature", "v1=" + signature)
                    .POST(HttpRequest.BodyPublishers.ofString(payload))
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                return DeliveryOutcome.success();
            }
            return DeliveryOutcome.failure("HTTP " + response.statusCode());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return DeliveryOutcome.failure("interrupted");
        } catch (IOException | IllegalArgumentException exception) {
            return DeliveryOutcome.failure(truncate(exception.getClass().getSimpleName() + ": " + exception.getMessage()));
        }
    }

    private String truncate(String value) {
        return value.length() <= 200 ? value : value.substring(0, 200);
    }
}
