terraform {
  required_version = ">= 1.7.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.40"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = merge(var.tags, {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
    })
  }
}

module "s3" {
  source         = "./modules/s3"
  project_name   = var.project_name
  aws_account_id = var.aws_account_id
  environment    = var.environment
  aws_region     = var.aws_region
}

module "glue" {
  source         = "./modules/glue"
  project_name   = var.project_name
  aws_account_id = var.aws_account_id
  environment    = var.environment
  aws_region     = var.aws_region
  bucket_name    = module.s3.bucket_name
  bucket_arn     = module.s3.bucket_arn
}

module "athena" {
  source        = "./modules/athena"
  project_name  = var.project_name
  environment   = var.environment
  bucket_name   = module.s3.bucket_name
  bucket_arn    = module.s3.bucket_arn
  glue_database = module.glue.database_name
}

# Bucket policy wired here (root module) to avoid circular dependency:
# s3 module needs glue.flink_role_arn, but glue module needs s3.bucket_arn.
resource "aws_s3_bucket_policy" "warehouse" {
  bucket = module.s3.bucket_name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowFlinkAccess"
        Effect = "Allow"
        Principal = {
          AWS = module.glue.flink_role_arn
        }
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket",
          "s3:GetBucketLocation",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts"
        ]
        Resource = [
          module.s3.bucket_arn,
          "${module.s3.bucket_arn}/*"
        ]
      }
    ]
  })

  depends_on = [module.s3, module.glue]
}
