package io.github.dhiyaancnirmal.messagerelay.outbox;

import java.util.Map;
import org.testcontainers.containers.localstack.LocalStackContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

/** The webhook-events queue and its dead-letter queue, shaped like the Terraform ones, on LocalStack. */
record LocalStackSqsQueues(SqsClient sqs, String eventsUrl, String deadLetterUrl) {

    static {
        // The application's SQS client uses the AWS SDK default credential chain; LocalStack accepts any key.
        System.setProperty("aws.accessKeyId", "test");
        System.setProperty("aws.secretAccessKey", "test");
    }

    static LocalStackSqsQueues create(LocalStackContainer localstack) {
        SqsClient sqs = SqsClient.builder()
                .endpointOverride(localstack.getEndpoint())
                .region(Region.of(localstack.getRegion()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(localstack.getAccessKey(), localstack.getSecretKey())))
                .build();
        String deadLetterUrl = sqs.createQueue(request -> request.queueName("message-relay-webhook-dlq")).queueUrl();
        String deadLetterArn = sqs.getQueueAttributes(request -> request
                        .queueUrl(deadLetterUrl)
                        .attributeNames(QueueAttributeName.QUEUE_ARN))
                .attributes()
                .get(QueueAttributeName.QUEUE_ARN);
        String eventsUrl = sqs.createQueue(request -> request
                        .queueName("message-relay-webhook-events")
                        .attributes(Map.of(
                                QueueAttributeName.REDRIVE_POLICY,
                                "{\"deadLetterTargetArn\":\"" + deadLetterArn + "\",\"maxReceiveCount\":\"5\"}")))
                .queueUrl();
        return new LocalStackSqsQueues(sqs, eventsUrl, deadLetterUrl);
    }

    boolean isEmpty(String queueUrl) {
        Map<QueueAttributeName, String> attributes = sqs.getQueueAttributes(request -> request
                        .queueUrl(queueUrl)
                        .attributeNames(
                                QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES,
                                QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE))
                .attributes();
        return "0".equals(attributes.get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES))
                && "0".equals(attributes.get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE));
    }
}
