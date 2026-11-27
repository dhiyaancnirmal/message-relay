terraform {
  required_version = ">= 1.16.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.73.0"
    }
  }
}

provider "aws" {
  region                      = var.aws_region
  access_key                  = var.localstack_access_key
  secret_key                  = var.localstack_secret_key
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    iam = var.localstack_endpoint
    sqs = var.localstack_endpoint
  }
}

resource "aws_sqs_queue" "webhook_dead_letter" {
  name                      = "${var.project_name}-webhook-dlq"
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "webhook_events" {
  name                       = "${var.project_name}-webhook-events"
  visibility_timeout_seconds = 30
  message_retention_seconds  = 345600
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.webhook_dead_letter.arn
    maxReceiveCount     = 5
  })
}

resource "aws_iam_role" "message_relay_service" {
  name = "${var.project_name}-service"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_policy" "webhook_queue_access" {
  name        = "${var.project_name}-webhook-queue-access"
  description = "Allows the message-relay service to publish webhook work and operate its dead-letter queue"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "PublishWebhookEvents"
        Effect = "Allow"
        Action = [
          "sqs:SendMessage",
          "sqs:GetQueueAttributes"
        ]
        Resource = aws_sqs_queue.webhook_events.arn
      },
      {
        Sid    = "OperateDeadLetterQueue"
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:ChangeMessageVisibility",
          "sqs:GetQueueAttributes"
        ]
        Resource = aws_sqs_queue.webhook_dead_letter.arn
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "webhook_queue_access" {
  role       = aws_iam_role.message_relay_service.name
  policy_arn = aws_iam_policy.webhook_queue_access.arn
}
