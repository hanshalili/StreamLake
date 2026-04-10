output "workgroup_name" {
  value = aws_athena_workgroup.stream_lake.name
}

output "workgroup_arn" {
  value = aws_athena_workgroup.stream_lake.arn
}
