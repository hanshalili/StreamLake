variable "project_name" {
  description = "Project name for resource naming"
  type        = string
}

variable "aws_account_id" {
  description = "AWS account ID used in bucket name"
  type        = string
}

variable "environment" {
  description = "Deployment environment"
  type        = string
}

variable "aws_region" {
  description = "AWS region"
  type        = string
}

