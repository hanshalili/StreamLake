# What the tables need on AWS: a bucket, a Glue database for each layer, and a place to ask questions.

terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

provider "aws" {
  region = var.region
}

resource "aws_s3_bucket" "lake" {
  bucket_prefix = "streamlake-"
  force_destroy = true # `terraform destroy` takes the made-up data with it
}

resource "aws_glue_catalog_database" "layer" {
  for_each     = toset(["bronze", "silver", "gold"])
  name         = each.key
  location_uri = "s3://${aws_s3_bucket.lake.bucket}/${each.key}"
}

resource "aws_athena_workgroup" "streamlake" {
  name          = "streamlake"
  force_destroy = true

  configuration {
    bytes_scanned_cutoff_per_query = 1073741824 # stops a query after 1 GB, because Athena bills by size

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }
  }
}
