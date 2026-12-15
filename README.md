SOURCE=mysql

SILVER_BUCKET=qa-lakehouse-silver-zone-992382450203

ICEBERG_DATABASE=analytics_silver

$env:TABLE_CONFIG_TABLE="dyb-analytics-nrt-table-config"
$env:SCHEMA_CONFIG_TABLE="dyb-analytics-nrt-schema-config" 


aws glue create-database `
  --database-input Name=analytics_silver `
  --region us-east-1 `
  --profile PDP-TEST-QA


aws glue get-database `
  --name analytics_silver `
  --region us-east-1 `
  --profile PDP-TEST-QA
  