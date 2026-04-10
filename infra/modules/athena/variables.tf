variable "project_name" {
  type = string
}

variable "environment" {
  type = string
}

variable "bucket_name" {
  description = "S3 bucket for Athena results"
  type        = string
}

variable "bucket_arn" {
  description = "S3 bucket ARN"
  type        = string
}

variable "glue_database" {
  description = "Glue catalog database name"
  type        = string
  default     = "stream_lake"
}
