package io.github.dhiyaancnirmal.messagerelay.outbox.sqs;

import io.github.dhiyaancnirmal.messagerelay.config.MessageRelayProperties;
import java.net.URI;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;

/**
 * Builds the SQS client when {@code message-relay.outbox.transport=sqs}. Credentials and, unless
 * configured, the region come from the AWS SDK default chains (for example an EC2 instance role).
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "message-relay.outbox", name = "transport", havingValue = "sqs")
class SqsTransportConfiguration {

    @Bean(destroyMethod = "close")
    SqsClient sqsClient(MessageRelayProperties properties) {
        MessageRelayProperties.Sqs sqs = properties.getOutbox().getSqs();
        if (sqs.getQueueUrl() == null || sqs.getQueueUrl().isBlank()) {
            throw new IllegalStateException("message-relay.outbox.sqs.queue-url is required when the outbox transport is sqs");
        }
        SqsClientBuilder builder = SqsClient.builder();
        if (sqs.getRegion() != null && !sqs.getRegion().isBlank()) {
            builder.region(Region.of(sqs.getRegion()));
        }
        if (sqs.getEndpoint() != null && !sqs.getEndpoint().isBlank()) {
            builder.endpointOverride(URI.create(sqs.getEndpoint()));
        }
        return builder.build();
    }
}
