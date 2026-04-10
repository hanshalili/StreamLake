output "bucket_name" {
  description = "S3 bucket name"
  value       = aws_s3_bucket.warehouse.bucket
}

output "bucket_arn" {
  description = "S3 bucket ARN"
  value       = aws_s3_bucket.warehouse.arn
}

output "bucket_domain_name" {
  description = "S3 bucket domain name"
  value       = aws_s3_bucket.warehouse.bucket_domain_name
}
