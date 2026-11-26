package io.github.dhiyaancnirmal.messagerelay.ratelimit;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

@Component
public class TokenBucketRateLimiter {

    private final MessageRelayProperties properties;
    private final Map<UUID, Bucket> buckets = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter(MessageRelayProperties properties) {
        this.properties = properties;
    }

    public boolean tryConsume(UUID accountId) {
        return bucket(accountId).tryConsume();
    }

    public long retryAfterMillis(UUID accountId) {
        return bucket(accountId).retryAfterMillis();
    }

    private Bucket bucket(UUID accountId) {
        return buckets.computeIfAbsent(accountId, ignored -> new Bucket(
                Math.max(1, properties.getRateLimit().getCapacity()),
                Math.max(0.1, properties.getRateLimit().getRefillPerSecond())));
    }

    private static class Bucket {
        private final double capacity;
        private final double refillPerSecond;
        private double tokens;
        private long lastRefillNanos;

        Bucket(double capacity, double refillPerSecond) {
            this.capacity = capacity;
            this.refillPerSecond = refillPerSecond;
            this.tokens = capacity;
            this.lastRefillNanos = System.nanoTime();
        }

        synchronized boolean tryConsume() {
            refill();
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return true;
            }
            return false;
        }

        synchronized long retryAfterMillis() {
            refill();
            if (tokens >= 1.0) {
                return 0;
            }
            return Math.max(1, (long) Math.ceil(((1.0 - tokens) / refillPerSecond) * 1000.0));
        }

        private void refill() {
            long now = System.nanoTime();
            double elapsedSeconds = (now - lastRefillNanos) / 1_000_000_000.0;
            if (elapsedSeconds > 0) {
                tokens = Math.min(capacity, tokens + elapsedSeconds * refillPerSecond);
                lastRefillNanos = now;
            }
        }
    }
}
