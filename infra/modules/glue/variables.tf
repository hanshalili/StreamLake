variable "project_name" {
  type = string
}

variable "aws_account_id" {
  type = string
}

variable "environment" {
  type = string
}

variable "aws_region" {
  type = string
}

variable "bucket_name" {
  description = "S3 bucket name for crawlers"
  type        = string
}

variable "bucket_arn" {
  description = "S3 bucket ARN for IAM policies"
  type        = string
}
