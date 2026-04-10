locals {
  bucket_name = "${var.project_name}-${var.aws_account_id}"
}

resource "aws_s3_bucket" "warehouse" {
  bucket        = local.bucket_name
  force_destroy = var.environment != "prod"
}

resource "aws_s3_bucket_versioning" "warehouse" {
  bucket = aws_s3_bucket.warehouse.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "warehouse" {
  bucket = aws_s3_bucket.warehouse.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "warehouse" {
  bucket                  = aws_s3_bucket.warehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "warehouse" {
  bucket = aws_s3_bucket.warehouse.id

  rule {
    id     = "warehouse-lifecycle"
    status = "Enabled"

    filter {
      prefix = "warehouse/"
    }

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 365
      storage_class = "GLACIER"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  rule {
    id     = "athena-results-cleanup"
    status = "Enabled"

    filter {
      prefix = "athena-results/"
    }

    expiration {
      days = 7
    }
  }

  rule {
    id     = "flink-checkpoints-cleanup"
    status = "Enabled"

    filter {
      prefix = "checkpoints/"
    }

    expiration {
      days = 3
    }
  }
}

# S3 directory structure (using prefix objects)
resource "aws_s3_object" "warehouse_prefixes" {
  for_each = toset([
    "warehouse/bronze/events/",
    "warehouse/silver/events/",
    "warehouse/gold/orders_per_minute/",
    "warehouse/gold/revenue_by_region/",
    "warehouse/gold/failed_payment_metrics/",
    "warehouse/gold/top_categories/",
    "warehouse/gold/revenue_per_minute/",
    "athena-results/",
    "checkpoints/",
  ])

  bucket  = aws_s3_bucket.warehouse.id
  key     = each.key
  content = ""
}
