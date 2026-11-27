package io.github.dhiyaancnirmal.messagerelay.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

/** Runs the SQS outbox transport against LocalStack SQS, with the same queue shape Terraform creates. */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
// Close the context before LocalStack stops so SQS consumers do not poll a dead endpoint.
@DirtiesContext
class SqsOutboxDeliveryIntegrationTest extends OutboxIntegrationTestSupport {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    @Container
    static LocalStackContainer localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:4.14.0"))
            .withServices(LocalStackContainer.Service.SQS);

    private static SqsClient testSqs;
    private static String queueUrl;

    static {
        // The application's SQS client uses the AWS SDK default credential chain; LocalStack accepts any key.
        System.setProperty("aws.accessKeyId", "test");
        System.setProperty("aws.secretAccessKey", "test");
    }

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("message-relay.carrier.enabled", () -> "false");
        registry.add("message-relay.outbox.transport", () -> "sqs");
        registry.add("message-relay.outbox.sqs.queue-url", SqsOutboxDeliveryIntegrationTest::queueUrl);
        registry.add("message-relay.outbox.sqs.endpoint", () -> localstack.getEndpoint().toString());
        registry.add("message-relay.outbox.sqs.region", localstack::getRegion);
        registry.add("message-relay.outbox.sqs.consumers", () -> "1");
        registry.add("message-relay.outbox.sqs.wait-time", () -> "1s");
        registry.add("message-relay.outbox.sqs.visibility-timeout", () -> "5s");
        registry.add("message-relay.outbox.workers", () -> "1");
        registry.add("message-relay.outbox.batch-size", () -> "5");
        registry.add("message-relay.outbox.poll-delay", () -> "10ms");
        registry.add("message-relay.outbox.stale-claim-timeout", () -> "2s");
        registry.add("message-relay.outbox.request-timeout", () -> "200ms");
        registry.add("message-relay.outbox.max-attempts", () -> "3");
        registry.add("message-relay.outbox.base-backoff", () -> "20ms");
        registry.add("message-relay.outbox.jitter-ratio", () -> "0");
        registry.add("message-relay.rate-limit.capacity", () -> "10000");
    }

    private static synchronized String queueUrl() {
        if (queueUrl == null) {
            testSqs = SqsClient.builder()
                    .endpointOverride(localstack.getEndpoint())
                    .region(Region.of(localstack.getRegion()))
                    .credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(localstack.getAccessKey(), localstack.getSecretKey())))
                    .build();
            String dlqUrl = testSqs.createQueue(request -> request.queueName("message-relay-webhook-dlq")).queueUrl();
            String dlqArn = testSqs.getQueueAttributes(request -> request
                            .queueUrl(dlqUrl)
                            .attributeNames(QueueAttributeName.QUEUE_ARN))
                    .attributes()
                    .get(QueueAttributeName.QUEUE_ARN);
            queueUrl = testSqs.createQueue(request -> request
                            .queueName("message-relay-webhook-events")
                            .attributes(Map.of(
                                    QueueAttributeName.REDRIVE_POLICY,
                                    "{\"deadLetterTargetArn\":\"" + dlqArn + "\",\"maxReceiveCount\":\"5\"}")))
                    .queueUrl();
        }
        return queueUrl;
    }

    @Test
    void deliversWebhookThroughSqsAndEmptiesTheQueue() {
        UUID accountId = createAccount();
        createEndpoint(accountId);
        UUID messageId = postMessage(accountId, "sqs-deliver-" + UUID.randomUUID());

        await(() -> webhookServer.requests().size() == 1, Duration.ofSeconds(10));
        await(() -> outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).getFirst().getStatus()
                == OutboxStatus.DELIVERED, Duration.ofSeconds(5));
        await(SqsOutboxDeliveryIntegrationTest::queueIsEmpty, Duration.ofSeconds(10));
    }

    @Test
    void failedDeliveryIsRepublishedWithTheSameEventId() {
        webhookServer.reset(1, false);
        UUID accountId = createAccount();
        createEndpoint(accountId);
        UUID messageId = postMessage(accountId, "sqs-retry-" + UUID.randomUUID());

        await(() -> webhookServer.requests().size() == 2, Duration.ofSeconds(10));

        assertThat(webhookServer.requests().get(1).header("X-MessageRelay-Event-Id"))
                .isEqualTo(webhookServer.requests().get(0).header("X-MessageRelay-Event-Id"));
        await(() -> outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).getFirst().getStatus()
                == OutboxStatus.DELIVERED, Duration.ofSeconds(5));
    }

    @Test
    void duplicateSqsMessageForADeliveredEventIsDeletedWithoutASecondWebhook() {
        UUID accountId = createAccount();
        createEndpoint(accountId);
        UUID messageId = postMessage(accountId, "sqs-duplicate-" + UUID.randomUUID());
        await(() -> outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).getFirst().getStatus()
                == OutboxStatus.DELIVERED, Duration.ofSeconds(10));
        await(SqsOutboxDeliveryIntegrationTest::queueIsEmpty, Duration.ofSeconds(10));
        String eventId = webhookServer.requests().getFirst().header("X-MessageRelay-Event-Id");

        testSqs.sendMessage(request -> request.queueUrl(queueUrl()).messageBody(eventId));

        await(SqsOutboxDeliveryIntegrationTest::queueIsEmpty, Duration.ofSeconds(10));
        assertThat(webhookServer.requests()).hasSize(1);
    }

    private static boolean queueIsEmpty() {
        Map<QueueAttributeName, String> attributes = testSqs.getQueueAttributes(request -> request
                        .queueUrl(queueUrl())
                        .attributeNames(
                                QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES,
                                QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE))
                .attributes();
        return "0".equals(attributes.get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES))
                && "0".equals(attributes.get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE));
    }
}
