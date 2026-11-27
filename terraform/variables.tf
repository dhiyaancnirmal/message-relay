variable "project_name" {
  type        = string
  description = "Name prefix for message-relay infrastructure"
  default     = "message-relay"
}

variable "aws_region" {
  type        = string
  description = "AWS region emulated by LocalStack"
  default     = "us-east-1"
}

variable "localstack_endpoint" {
  type        = string
  description = "LocalStack edge endpoint; Terraform must never target a real AWS endpoint"
  default     = "http://localhost:4566"

  validation {
    condition     = can(regex("^https?://(localhost|127\\.0\\.0\\.1)(:|/)", var.localstack_endpoint))
    error_message = "localstack_endpoint must be a localhost URL so this configuration cannot target real AWS."
  }
}

variable "localstack_access_key" {
  type        = string
  description = "Dummy LocalStack access key"
  default     = "test"
}

variable "localstack_secret_key" {
  type        = string
  description = "Dummy LocalStack secret key"
  default     = "test"
  sensitive   = true
}
