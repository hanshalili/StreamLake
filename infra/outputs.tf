output "bucket_name" {
  description = "S3 bucket name for the data warehouse"
  value       = module.s3.bucket_name
}

output "bucket_arn" {
  description = "S3 bucket ARN"
  value       = module.s3.bucket_arn
}

output "warehouse_path" {
  description = "S3 warehouse base path for Iceberg tables"
  value       = "s3://${module.s3.bucket_name}/warehouse"
}

output "athena_results_path" {
  description = "S3 path for Athena query results"
  value       = "s3://${module.s3.bucket_name}/athena-results/"
}

output "athena_workgroup" {
  description = "Athena workgroup name"
  value       = module.athena.workgroup_name
}

output "glue_database" {
  description = "Glue catalog database name"
  value       = module.glue.database_name
}

output "glue_role_arn" {
  description = "IAM role ARN for Glue crawlers"
  value       = module.glue.glue_role_arn
}

output "flink_role_arn" {
  description = "IAM role ARN for Flink to access S3 and Glue"
  value       = module.glue.flink_role_arn
}
