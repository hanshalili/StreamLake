resource "aws_athena_workgroup" "stream_lake" {
  name        = "${var.project_name}-${var.environment}"
  description = "Athena workgroup for Stream Lake analytics queries"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 10737418240  # 10 GB safety limit

    result_configuration {
      output_location = "s3://${var.bucket_name}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# =============================================================================
# Pre-defined Named Queries for quick access in Athena console
# =============================================================================
resource "aws_athena_named_query" "revenue_last_hour" {
  name        = "revenue_last_hour"
  workgroup   = aws_athena_workgroup.stream_lake.id
  database    = var.glue_database
  description = "Total revenue in the last hour from gold layer"

  query = <<-SQL
    SELECT
      DATE_FORMAT(window_start, '%Y-%m-%d %H:%i') AS window,
      SUM(total_revenue)                          AS revenue,
      SUM(order_count)                            AS orders,
      ROUND(SUM(total_revenue) / NULLIF(SUM(order_count), 0), 2) AS avg_order_value
    FROM gold_revenue_per_minute
    WHERE window_start >= NOW() - INTERVAL '1' HOUR
    GROUP BY DATE_FORMAT(window_start, '%Y-%m-%d %H:%i')
    ORDER BY window DESC;
  SQL
}

resource "aws_athena_named_query" "top_regions_today" {
  name        = "top_regions_today"
  workgroup   = aws_athena_workgroup.stream_lake.id
  database    = var.glue_database
  description = "Revenue by region for today"

  query = <<-SQL
    SELECT
      region,
      ROUND(SUM(revenue), 2)          AS total_revenue,
      SUM(transaction_count)          AS transactions,
      ROUND(AVG(avg_order_value), 2)  AS avg_order_value
    FROM gold_revenue_by_region
    WHERE CAST(window_start AS DATE) = CURRENT_DATE
    GROUP BY region
    ORDER BY total_revenue DESC;
  SQL
}

resource "aws_athena_named_query" "failed_payments_today" {
  name        = "failed_payments_today"
  workgroup   = aws_athena_workgroup.stream_lake.id
  database    = var.glue_database
  description = "Failed payment rate analysis for today"

  query = <<-SQL
    SELECT
      DATE_FORMAT(window_start, '%Y-%m-%d %H:00') AS hour,
      SUM(failed_count)                            AS failed_payments,
      SUM(total_count)                             AS total_payments,
      ROUND(AVG(failure_rate) * 100, 2)            AS avg_failure_rate_pct
    FROM gold_failed_payment_metrics
    WHERE CAST(window_start AS DATE) = CURRENT_DATE
    GROUP BY DATE_FORMAT(window_start, '%Y-%m-%d %H:00')
    ORDER BY hour DESC;
  SQL
}

resource "aws_athena_named_query" "top_categories" {
  name        = "top_categories_today"
  workgroup   = aws_athena_workgroup.stream_lake.id
  database    = var.glue_database
  description = "Top product categories by revenue today"

  query = <<-SQL
    SELECT
      category,
      ROUND(SUM(revenue), 2) AS total_revenue,
      SUM(order_count)       AS total_orders,
      ROUND(SUM(revenue) / NULLIF(SUM(order_count), 0), 2) AS avg_revenue_per_order
    FROM gold_top_categories
    WHERE CAST(window_start AS DATE) = CURRENT_DATE
    GROUP BY category
    ORDER BY total_revenue DESC;
  SQL
}

resource "aws_athena_named_query" "raw_event_sample" {
  name        = "raw_event_sample"
  workgroup   = aws_athena_workgroup.stream_lake.id
  database    = var.glue_database
  description = "Sample 100 raw events from bronze layer"

  query = <<-SQL
    SELECT *
    FROM bronze_events
    ORDER BY ingest_time DESC
    LIMIT 100;
  SQL
}
