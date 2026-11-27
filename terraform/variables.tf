variable "project_name" {
  type        = string
  description = "Name prefix for message-relay infrastructure"
  default     = "message-relay"
}

variable "aws_region" {
  type        = string
  description = "AWS region (emulated by LocalStack in the default workspace)"
  default     = "us-east-1"
}

variable "localstack_endpoint" {
  type        = string
  description = "LocalStack edge endpoint used outside the aws workspace"
  default     = "http://localhost:4566"

  validation {
    condition     = can(regex("^https?://(localhost|127\\.0\\.0\\.1)(:|/)", var.localstack_endpoint))
    error_message = "localstack_endpoint must be a localhost URL; real AWS is only reachable from the aws workspace."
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

variable "create_instance" {
  type        = bool
  description = "Create the single EC2 host that runs the app, Postgres and the measurement harness"
  default     = false
}

variable "instance_type" {
  type        = string
  description = "EC2 instance type for the measurement host"
  default     = "c7a.xlarge"
}

variable "host_lifetime_minutes" {
  type        = number
  description = "Minutes after boot when the measurement host shuts down and terminates itself"
  default     = 150
}

variable "ami_id" {
  type        = string
  description = "AMI for the measurement host; null looks up the latest Amazon Linux 2023 x86_64 image"
  default     = null
}

variable "ssh_public_key" {
  type        = string
  description = "OpenSSH public key for the measurement host"
  default     = null
}

variable "ssh_ingress_cidr" {
  type        = string
  description = "Single /32 allowed to reach the measurement host on port 22"
  default     = null

  validation {
    condition     = var.ssh_ingress_cidr == null || can(regex("/32$", var.ssh_ingress_cidr))
    error_message = "ssh_ingress_cidr must be a single /32 address."
  }
}
