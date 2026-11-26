package io.github.dhiyaancnirmal.messagerelay.outbox;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

@Component
public class CircuitBreakerRegistry {

    private final MessageRelayProperties properties;
    private final Map<UUID, Breaker> breakers = new ConcurrentHashMap<>();

    public CircuitBreakerRegistry(MessageRelayProperties properties) {
        this.properties = properties;
    }

    public boolean tryPermit(UUID endpointId, Instant now) {
        if (!properties.getCircuitBreaker().isEnabled()) {
            return true;
        }
        return breakers.computeIfAbsent(endpointId, ignored -> new Breaker()).tryPermit(now);
    }

    public Instant retryAt(UUID endpointId, Instant now) {
        return breakers.computeIfAbsent(endpointId, ignored -> new Breaker()).retryAt(now);
    }

    public void success(UUID endpointId) {
        breakers.computeIfAbsent(endpointId, ignored -> new Breaker()).success();
    }

    public void failure(UUID endpointId, Instant now) {
        breakers.computeIfAbsent(endpointId, ignored -> new Breaker())
                .failure(now, properties.getCircuitBreaker().getFailureThreshold(), properties.getCircuitBreaker().getOpenDuration().toMillis());
    }

    private static class Breaker {
        private int consecutiveFailures;
        private Instant openUntil;
        private boolean probeInFlight;

        synchronized boolean tryPermit(Instant now) {
            if (openUntil == null) {
                return true;
            }
            if (now.isBefore(openUntil) || probeInFlight) {
                return false;
            }
            probeInFlight = true;
            return true;
        }

        synchronized Instant retryAt(Instant now) {
            if (openUntil != null && now.isBefore(openUntil)) {
                return openUntil;
            }
            return now.plusMillis(100);
        }

        synchronized void success() {
            consecutiveFailures = 0;
            openUntil = null;
            probeInFlight = false;
        }

        synchronized void failure(Instant now, int failureThreshold, long openDurationMillis) {
            boolean wasProbe = probeInFlight;
            probeInFlight = false;
            consecutiveFailures++;
            if (wasProbe || consecutiveFailures >= failureThreshold) {
                openUntil = now.plusMillis(openDurationMillis);
                consecutiveFailures = 0;
            }
        }
    }
}
