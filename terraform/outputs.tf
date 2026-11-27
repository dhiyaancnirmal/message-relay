output "webhook_events_queue_url" {
  description = "URL of the primary webhook events queue"
  value       = aws_sqs_queue.webhook_events.url
}

output "webhook_events_queue_arn" {
  description = "ARN of the primary webhook events queue"
  value       = aws_sqs_queue.webhook_events.arn
}

output "webhook_dead_letter_queue_url" {
  description = "URL of the webhook dead-letter queue"
  value       = aws_sqs_queue.webhook_dead_letter.url
}

output "service_role_arn" {
  description = "ARN of the IAM role that represents the service in AWS-oriented deployments"
  value       = aws_iam_role.message_relay_service.arn
}

output "host_public_ip" {
  description = "Public IPv4 address of the measurement host, when created"
  value       = try(aws_instance.host[0].public_ip, null)
}

output "host_instance_id" {
  description = "Instance ID of the measurement host, when created"
  value       = try(aws_instance.host[0].id, null)
}
