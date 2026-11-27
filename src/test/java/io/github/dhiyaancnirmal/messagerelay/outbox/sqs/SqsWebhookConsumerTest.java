package io.github.dhiyaancnirmal.messagerelay.outbox.sqs;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class SqsWebhookConsumerTest {

    @Test
    void refusesAVisibilityTimeoutThatADeliveryAttemptCouldOutlast() {
        MessageRelayProperties properties = properties(Duration.ofSeconds(1), Duration.ofSeconds(3));

        assertThatThrownBy(() -> new SqsWebhookConsumer(null, null, null, properties))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("visibility-timeout");
    }

    @Test
    void acceptsAVisibilityTimeoutOfFourRequestTimeouts() {
        MessageRelayProperties properties = properties(Duration.ofSeconds(1), Duration.ofSeconds(4));

        assertThatCode(() -> new SqsWebhookConsumer(null, null, null, properties)).doesNotThrowAnyException();
    }

    private static MessageRelayProperties properties(Duration requestTimeout, Duration visibilityTimeout) {
        MessageRelayProperties properties = new MessageRelayProperties();
        properties.getOutbox().setRequestTimeout(requestTimeout);
        properties.getOutbox().getSqs().setVisibilityTimeout(visibilityTimeout);
        return properties;
    }
}
