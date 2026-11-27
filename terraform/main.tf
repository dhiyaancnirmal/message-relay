terraform {
  required_version = ">= 1.16.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.73.0"
    }
  }
}

locals {
  # The default workspace targets LocalStack. Only the "aws" workspace, which keeps its own state
  # under terraform.tfstate.d/aws/, uses real AWS endpoints and the default credential chain.
  real_aws = terraform.workspace == "aws"
  tags     = { Project = var.project_name }
}

provider "aws" {
  region                      = var.aws_region
  access_key                  = local.real_aws ? null : var.localstack_access_key
  secret_key                  = local.real_aws ? null : var.localstack_secret_key
  skip_credentials_validation = !local.real_aws
  skip_metadata_api_check     = !local.real_aws
  skip_requesting_account_id  = !local.real_aws

  endpoints {
    ec2 = local.real_aws ? null : var.localstack_endpoint
    iam = local.real_aws ? null : var.localstack_endpoint
    sqs = local.real_aws ? null : var.localstack_endpoint
    sts = local.real_aws ? null : var.localstack_endpoint
  }

  default_tags {
    tags = local.tags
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
  receive_wait_time_seconds  = 1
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
          Service = ["ecs-tasks.amazonaws.com", "ec2.amazonaws.com"]
        }
        Action = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_policy" "webhook_queue_access" {
  name        = "${var.project_name}-webhook-queue-access"
  description = "Allows the message-relay service to publish, consume and dead-letter webhook work"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "RelayAndConsumeWebhookEvents"
        Effect = "Allow"
        Action = [
          "sqs:SendMessage",
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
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

# Measurement host: one instance running the app, Postgres in Docker, the webhook receiver and k6,
# with the service role attached so the app reaches SQS through instance credentials.

resource "aws_iam_instance_profile" "message_relay_service" {
  count = var.create_instance ? 1 : 0
  name  = "${var.project_name}-service"
  role  = aws_iam_role.message_relay_service.name
}

data "aws_ami" "al2023" {
  count       = var.create_instance && var.ami_id == null ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_key_pair" "operator" {
  count      = var.create_instance ? 1 : 0
  key_name   = "${var.project_name}-operator"
  public_key = var.ssh_public_key

  lifecycle {
    precondition {
      condition     = var.ssh_public_key != null
      error_message = "ssh_public_key is required when create_instance is true."
    }
  }
}

resource "aws_security_group" "host" {
  count       = var.create_instance ? 1 : 0
  name        = "${var.project_name}-host"
  description = "SSH from the operator only; all egress"

  ingress {
    description = "SSH from the operator"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.ssh_ingress_cidr]
  }

  egress {
    description = "Package installs, SQS and image pulls"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  lifecycle {
    precondition {
      condition     = var.ssh_ingress_cidr != null
      error_message = "ssh_ingress_cidr is required when create_instance is true."
    }
  }
}

resource "aws_instance" "host" {
  count                       = var.create_instance ? 1 : 0
  ami                         = coalesce(var.ami_id, try(data.aws_ami.al2023[0].id, null))
  instance_type               = var.instance_type
  key_name                    = aws_key_pair.operator[0].key_name
  vpc_security_group_ids      = [aws_security_group.host[0].id]
  iam_instance_profile        = aws_iam_instance_profile.message_relay_service[0].name
  associate_public_ip_address = true

  # Dead-man switch: the host shuts itself down after host_lifetime_minutes and, because of this
  # setting, the shutdown terminates it, so a forgotten host stops costing money.
  instance_initiated_shutdown_behavior = "terminate"

  metadata_options {
    http_tokens = "required"
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 30
    delete_on_termination = true
    tags                  = merge(local.tags, { Name = "${var.project_name}-host" })
  }

  user_data = <<-EOT
    #!/bin/bash
    set -euxo pipefail
    shutdown -h +${var.host_lifetime_minutes}
    dnf install -y docker git java-21-amazon-corretto-headless python3.11 tar gzip
    systemctl enable --now docker
    usermod -aG docker ec2-user
    docker pull postgres:17
    touch /var/tmp/message-relay-ready
  EOT

  tags = { Name = "${var.project_name}-host" }
}
