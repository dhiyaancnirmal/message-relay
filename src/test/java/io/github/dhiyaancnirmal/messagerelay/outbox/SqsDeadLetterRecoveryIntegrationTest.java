package io.github.dhiyaancnirmal.messagerelay.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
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
import software.amazon.awssdk.services.sqs.model.Message;

/**
 * With no consumers running, published events wait in the queue. A message SQS moved to the
 * dead-letter queue must come back: the drain returns its row to PENDING and the relay republishes it.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext
class SqsDeadLetterRecoveryIntegrationTest extends OutboxIntegrationTestSupport {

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
        registry.add("message-relay.outbox.sqs.consumers", () -> "0");
        registry.add("message-relay.outbox.sqs.wait-time", () -> "1s");
        registry.add("message-relay.outbox.workers", () -> "1");
        registry.add("message-relay.outbox.poll-delay", () -> "10ms");
        registry.add("message-relay.rate-limit.capacity", () -> "10000");
    }

    private static synchronized LocalStackSqsQueues queues() {
        if (queues == null) {
            queues = LocalStackSqsQueues.create(localstack);
        }
        return queues;
    }

    @Test
    void deadLetteredMessageIsRepublishedFromTheOutbox() {
        UUID accountId = createAccount();
        createEndpoint(accountId);
        UUID messageId = postMessage(accountId, "dead-letter-recovery-" + UUID.randomUUID());
        await(() -> outbox(messageId).getStatus() == OutboxStatus.PUBLISHED, Duration.ofSeconds(10));
        Instant firstPublish = outbox(messageId).getClaimedAt();
        String eventId = outbox(messageId).getId().toString();

        // Take the published message off the events queue and dead-letter it, as SQS does after
        // maxReceiveCount receives without a delete.
        Message published = receiveOne(queues().eventsUrl());
        assertThat(published.body()).isEqualTo(eventId);
        queues().sqs().deleteMessage(request -> request
                .queueUrl(queues().eventsUrl())
                .receiptHandle(published.receiptHandle()));
        queues().sqs().sendMessage(request -> request.queueUrl(queues().deadLetterUrl()).messageBody(eventId));

        await(() -> outbox(messageId).getStatus() == OutboxStatus.PUBLISHED
                && outbox(messageId).getClaimedAt().isAfter(firstPublish), Duration.ofSeconds(10));
        assertThat(receiveOne(queues().eventsUrl()).body()).isEqualTo(eventId);
        await(() -> queues().isEmpty(queues().deadLetterUrl()), Duration.ofSeconds(10));
    }

    private OutboxEvent outbox(UUID messageId) {
        return outboxEventRepository.findByMessageIdOrderByCreatedAt(messageId).getFirst();
    }

    private static Message receiveOne(String queueUrl) {
        List<Message> messages = queues().sqs().receiveMessage(request -> request
                        .queueUrl(queueUrl)
                        .maxNumberOfMessages(1)
                        .waitTimeSeconds(5))
                .messages();
        assertThat(messages).hasSize(1);
        return messages.getFirst();
    }
}
