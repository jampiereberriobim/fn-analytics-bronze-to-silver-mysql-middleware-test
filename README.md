SOURCE=mysql

SILVER_BUCKET=qa-lakehouse-silver-zone-992382450203

ICEBERG_DATABASE=pdp-analytics-silver-qa

$env:TABLE_CONFIG_TABLE="dyb-analytics-nrt-table-config"
$env:SCHEMA_CONFIG_TABLE="dyb-analytics-nrt-schema-config"


aws glue create-database `
  --database-input Name=pdp-analytics-silver-qa `
  --region us-east-1 `
  --profile PDP-TEST-QA


aws glue get-database `
  --name pdp-analytics-silver-qa `
  --region us-east-1 `
  --profile PDP-TEST-QA
