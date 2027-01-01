-- The tables are files in S3. AWS Glue keeps the list of them, which is where Athena looks.
-- Terraform makes the three databases and tells each one which folder of the bucket is its own.
CREATE CATALOG lake WITH (
    'type' = 'iceberg',
    'catalog-impl' = 'org.apache.iceberg.aws.glue.GlueCatalog',
    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO'
);
