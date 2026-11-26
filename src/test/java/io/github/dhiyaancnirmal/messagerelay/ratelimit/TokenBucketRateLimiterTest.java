package io.github.dhiyaancnirmal.messagerelay.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class TokenBucketRateLimiterTest {

    @Test
    void consumesCapacityAndRefillsOverTime() throws Exception {
        MessageRelayProperties properties = new MessageRelayProperties();
        properties.getRateLimit().setCapacity(2);
        properties.getRateLimit().setRefillPerSecond(20);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(properties);
        UUID accountId = UUID.randomUUID();

        assertThat(limiter.tryConsume(accountId)).isTrue();
        assertThat(limiter.tryConsume(accountId)).isTrue();
        assertThat(limiter.tryConsume(accountId)).isFalse();
        assertThat(limiter.retryAfterMillis(accountId)).isPositive();

        Thread.sleep(100);
        assertThat(limiter.tryConsume(accountId)).isTrue();
    }

    @Test
    void accountsHaveIndependentBuckets() {
        MessageRelayProperties properties = new MessageRelayProperties();
        properties.getRateLimit().setCapacity(1);
        properties.getRateLimit().setRefillPerSecond(1);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(properties);

        assertThat(limiter.tryConsume(UUID.randomUUID())).isTrue();
        assertThat(limiter.tryConsume(UUID.randomUUID())).isTrue();
    }
}
