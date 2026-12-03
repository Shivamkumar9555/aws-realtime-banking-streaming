variable "project_name" {
  description = "Short project identifier used as resource prefix."
  type        = string
  default     = "realtime-banking"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "aws_region" {
  description = "AWS region where banking streaming infrastructure is deployed."
  type        = string
  default     = "us-east-1"
}

variable "vpc_cidr" {
  description = "CIDR block for the dedicated banking streaming VPC."
  type        = string
  default     = "10.40.0.0/16"
}

variable "enable_nat_gateway" {
  description = "Provision a NAT Gateway so private subnets can reach public AWS APIs or package repos."
  type        = bool
  default     = true
}

variable "msk_kafka_version" {
  description = "Apache Kafka engine version on Amazon MSK."
  type        = string
  default     = "3.6.0"
}

variable "msk_instance_type" {
  description = "EC2 instance type for Amazon MSK brokers."
  type        = string
  default     = "kafka.t3.small"
}

variable "msk_broker_count" {
  description = "Number of MSK brokers (must be a multiple of 2 matching the 2 AZs)."
  type        = number
  default     = 2
}

variable "msk_ebs_volume_size_gb" {
  description = "EBS storage size per MSK broker in GiB."
  type        = number
  default     = 50
}

variable "emr_release_label" {
  description = "Amazon EMR Serverless release label."
  type        = string
  default     = "emr-7.1.0"
}

variable "github_repository" {
  description = "GitHub repository allowed to assume the CI/CD OIDC role (format: owner/repo)."
  type        = string
  default     = "your-org/aws-realtime-banking-streaming"
}

variable "create_github_oidc_provider" {
  description = "Whether to create the GitHub Actions OIDC provider (set false if one already exists in the AWS account)."
  type        = bool
  default     = true
}

variable "existing_github_oidc_provider_arn" {
  description = "Existing GitHub OIDC provider ARN if create_github_oidc_provider is false."
  type        = string
  default     = ""
}
