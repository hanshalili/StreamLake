output "database_name" {
  value = aws_glue_catalog_database.stream_lake.name
}

output "glue_role_arn" {
  value = aws_iam_role.glue_crawler.arn
}

output "flink_role_arn" {
  value = aws_iam_role.flink.arn
}

output "bronze_crawler_name" {
  value = aws_glue_crawler.bronze.name
}

output "silver_crawler_name" {
  value = aws_glue_crawler.silver.name
}

output "gold_crawler_name" {
  value = aws_glue_crawler.gold.name
}
