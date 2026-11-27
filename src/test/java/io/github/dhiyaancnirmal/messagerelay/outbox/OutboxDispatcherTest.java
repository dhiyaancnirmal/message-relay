package io.github.dhiyaancnirmal.messagerelay.outbox;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class OutboxDispatcherTest {

    @Test
    void refusesAStaleClaimTimeoutThatASlowBatchCouldOutlast() {
        // 8 sequential 500 ms timeouts take 4 s; a 1 s stale claim would let another worker redeliver the batch.
        MessageRelayProperties properties = properties(8, 1, Duration.ofSeconds(1));

        assertThatThrownBy(() -> new OutboxDispatcher(null, null, null, properties))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stale-claim-timeout");
    }

    @Test
    void acceptsAStaleClaimTimeoutOfTwiceTheSlowestBatch() {
        // 8 webhooks at once: the slowest batch is one 500 ms timeout.
        MessageRelayProperties properties = properties(8, 8, Duration.ofSeconds(1));

        assertThatCode(() -> new OutboxDispatcher(null, null, null, properties)).doesNotThrowAnyException();
    }

    private static MessageRelayProperties properties(int batchSize, int deliveryConcurrency, Duration staleClaimTimeout) {
        MessageRelayProperties properties = new MessageRelayProperties();
        properties.getOutbox().setBatchSize(batchSize);
        properties.getOutbox().setDeliveryConcurrency(deliveryConcurrency);
        properties.getOutbox().setRequestTimeout(Duration.ofMillis(500));
        properties.getOutbox().setStaleClaimTimeout(staleClaimTimeout);
        return properties;
    }
}
