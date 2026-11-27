package io.github.dhiyaancnirmal.messagerelay.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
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

    private static LocalStackSqsQueues queues;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("message-relay.carrier.enabled", () -> "false");
        registry.add("message-relay.outbox.transport", () -> "sqs");
        registry.add("message-relay.outbox.sqs.queue-url", () -> queues().eventsUrl());
        registry.add("message-relay.outbox.sqs.dead-letter-queue-url", () -> queues().deadLetterUrl());
        registry.add("message-relay.outbox.sqs.endpoint", () -> localstack.getEndpoint().toString());
        registry.add("message-relay.outbox.sqs.region", localstack::getRegion);
        registry.add("message-relay.outbox.sqs.consumers", () -> "1");
        registry.add("message-relay.outbox.sqs.wait-time", () -> "1s");
        registry.add("message-relay.outbox.sqs.visibility-timeout", () -> "5s");
        registry.add("message-relay.outbox.workers", () -> "1");
        registry.add("message-relay.outbox.batch-size", () -> "5");
        registry.add("message-relay.outbox.poll-delay", () -> "10ms");
        registry.add("message-relay.outbox.stale-claim-timeout", () -> "2s");
        registry.add("message-relay.outbox.request-timeout", () -> "1s");
        registry.add("message-relay.outbox.max-attempts", () -> "3");
        registry.add("message-relay.outbox.base-backoff", () -> "20ms");
        registry.add("message-relay.outbox.jitter-ratio", () -> "0");
        registry.add("message-relay.rate-limit.capacity", () -> "10000");
    }

    private static synchronized LocalStackSqsQueues queues() {
        if (queues == null) {
            queues = LocalStackSqsQueues.create(localstack);
        }
        return queues;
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

        queues().sqs().sendMessage(request -> request.queueUrl(queues().eventsUrl()).messageBody(eventId));

        await(SqsOutboxDeliveryIntegrationTest::queueIsEmpty, Duration.ofSeconds(10));
        assertThat(webhookServer.requests()).hasSize(1);
    }

    @Test
    void deadLetteredMessageForADeliveredEventIsDrainedWithoutASecondWebhook() {
        UUID accountId = createAccount();
        createEndpoint(accountId);
        UUID messageId = postMessage(accountId, "sqs-dead-letter-" + UUID.randomUUID());
        await(() -> outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).getFirst().getStatus()
                == OutboxStatus.DELIVERED, Duration.ofSeconds(10));
        String eventId = webhookServer.requests().getFirst().header("X-MessageRelay-Event-Id");

        queues().sqs().sendMessage(request -> request.queueUrl(queues().deadLetterUrl()).messageBody(eventId));

        await(() -> queues().isEmpty(queues().deadLetterUrl()), Duration.ofSeconds(10));
        assertThat(webhookServer.requests()).hasSize(1);
        assertThat(outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).getFirst().getStatus())
                .isEqualTo(OutboxStatus.DELIVERED);
    }

    @Test
    void oneConsumerDeliversReceivedMessagesInParallel() throws Exception {
        Duration elapsed = deliverSlowWebhooks(20, Duration.ofMillis(200));

        // A single consumer delivering 20 webhooks one at a time would need at least 4 s.
        assertThat(elapsed).isLessThan(Duration.ofMillis(2500));
        await(SqsOutboxDeliveryIntegrationTest::queueIsEmpty, Duration.ofSeconds(10));
    }

    private static boolean queueIsEmpty() {
        return queues().isEmpty(queues().eventsUrl());
    }
}
