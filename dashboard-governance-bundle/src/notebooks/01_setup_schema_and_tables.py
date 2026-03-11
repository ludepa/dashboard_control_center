# Databricks notebook source
# MAGIC %md
# MAGIC # Dashboard Governance - Schema & Table Setup
# MAGIC Creates the catalog schema and all dimension, fact, bridge, and aggregate tables/views.

# COMMAND ----------

dbutils.widgets.text("catalog", "dashboard_governance")
dbutils.widgets.text("schema", "reporting")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

print(f"Setting up {CATALOG}.{SCHEMA}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.dim_dashboards (
  dashboard_id        STRING    NOT NULL COMMENT 'Lakeview dashboard UUID',
  dashboard_name      STRING    COMMENT 'Display name of the dashboard',
  workspace_path      STRING    COMMENT 'Workspace path where dashboard is stored',
  dashboard_url       STRING    COMMENT 'Full URL to open the dashboard',
  lifecycle_state     STRING    COMMENT 'ACTIVE, TRASHED, etc.',
  created_by          STRING    COMMENT 'User who created the dashboard',
  created_timestamp   TIMESTAMP COMMENT 'Dashboard creation time',
  updated_by          STRING    COMMENT 'User who last updated the dashboard',
  updated_timestamp   TIMESTAMP COMMENT 'Last update time',
  owner_user_name     STRING    COMMENT 'Current owner of the dashboard',
  publish_status      STRING    COMMENT 'PUBLISHED or DRAFT',
  serialized_dashboard STRING   COMMENT 'Raw dashboard JSON for lineage parsing',
  _loaded_at          TIMESTAMP COMMENT 'ETL load timestamp'
)
USING DELTA
COMMENT 'Dimension table of all Lakeview (AI/BI) dashboards in the workspace'
""")
print("Created dim_dashboards")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.fact_dashboard_usage AS
SELECT
  query_source.dashboard_id                       AS dashboard_id,
  COALESCE(executed_by_user_id, executed_as_user_id) AS user_id,
  COALESCE(executed_by, executed_as)               AS user_name,
  start_time                                       AS access_ts,
  end_time,
  total_duration_ms,
  read_bytes,
  produced_rows,
  statement_type,
  client_application,
  from_result_cache,
  statement_id
FROM system.query.history
WHERE query_source.dashboard_id IS NOT NULL
  AND execution_status = 'FINISHED'
  AND query_source.dashboard_id IN (
    SELECT dashboard_id FROM {CATALOG}.{SCHEMA}.dim_dashboards WHERE lifecycle_state = 'ACTIVE'
  )
""")
print("Created fact_dashboard_usage")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.agg_dashboard_usage_180d AS
SELECT
  dashboard_id,
  COUNT(*)                                        AS total_views,
  COUNT(DISTINCT user_id)                         AS distinct_users_last_180_days,
  MAX(access_ts)                                  AS last_access_ts,
  DATEDIFF(current_date(), DATE(MAX(access_ts)))  AS days_since_last_access,
  MIN(access_ts)                                  AS first_access_ts,
  AVG(total_duration_ms)                          AS avg_query_duration_ms
FROM {CATALOG}.{SCHEMA}.fact_dashboard_usage
WHERE access_ts >= date_sub(current_date(), 180)
GROUP BY dashboard_id
""")
print("Created agg_dashboard_usage_180d")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.bridge_dashboard_dataset AS
SELECT DISTINCT
  entity_id                   AS dashboard_id,
  source_table_full_name      AS dataset_full_name,
  source_type                 AS relation_type,
  entity_type                 AS consumer_type
FROM system.access.table_lineage
WHERE entity_type IN ('DASHBOARD_V3', 'DBSQL_DASHBOARD')
  AND source_table_full_name IS NOT NULL
  AND entity_id IN (
    SELECT dashboard_id FROM {CATALOG}.{SCHEMA}.dim_dashboards WHERE lifecycle_state = 'ACTIVE'
  )
""")
print("Created bridge_dashboard_dataset")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.dim_datasets AS
SELECT DISTINCT
  b.dataset_full_name,
  SPLIT(b.dataset_full_name, '\\\\.')[0]  AS catalog_name,
  SPLIT(b.dataset_full_name, '\\\\.')[1]  AS schema_name,
  SPLIT(b.dataset_full_name, '\\\\.')[2]  AS table_name,
  b.relation_type                        AS source_type
FROM {CATALOG}.{SCHEMA}.bridge_dashboard_dataset b
""")
print("Created dim_datasets")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.kpi_overview AS
WITH dashboard_count AS (
  SELECT COUNT(DISTINCT dashboard_id) AS total_reports
  FROM {CATALOG}.{SCHEMA}.dim_dashboards
  WHERE lifecycle_state = 'ACTIVE'
),
reports_with_usage AS (
  SELECT COUNT(DISTINCT a.dashboard_id) AS reports_with_usage
  FROM {CATALOG}.{SCHEMA}.agg_dashboard_usage_180d a
  JOIN {CATALOG}.{SCHEMA}.dim_dashboards d ON a.dashboard_id = d.dashboard_id
  WHERE d.lifecycle_state = 'ACTIVE'
),
distinct_users AS (
  SELECT COUNT(DISTINCT user_id) AS distinct_active_users
  FROM {CATALOG}.{SCHEMA}.fact_dashboard_usage
  WHERE access_ts >= date_sub(current_date(), 180)
)
SELECT
  dc.total_reports,
  rwu.reports_with_usage,
  dc.total_reports - rwu.reports_with_usage AS reports_without_usage,
  du.distinct_active_users,
  current_timestamp() AS computed_at
FROM dashboard_count dc
CROSS JOIN reports_with_usage rwu
CROSS JOIN distinct_users du
""")
print("Created kpi_overview")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.vw_dashboard_inventory AS
SELECT
  d.dashboard_url,
  d.dashboard_name                                  AS report_name,
  d.created_by,
  d.updated_by                                      AS modified_by,
  d.created_timestamp,
  d.updated_timestamp,
  COALESCE(a.days_since_last_access, -1)            AS days_since_last_access,
  COALESCE(a.distinct_users_last_180_days, 0)       AS distinct_users_last_180_days,
  COALESCE(a.total_views, 0)                        AS total_views_last_180_days,
  COALESCE(a.avg_query_duration_ms, 0)              AS avg_query_duration_ms,
  ds.datasources,
  d.lifecycle_state,
  d.publish_status,
  d.dashboard_id
FROM {CATALOG}.{SCHEMA}.dim_dashboards d
LEFT JOIN {CATALOG}.{SCHEMA}.agg_dashboard_usage_180d a
  ON d.dashboard_id = a.dashboard_id
LEFT JOIN (
  SELECT
    dashboard_id,
    CONCAT_WS(', ', COLLECT_SET(dataset_full_name)) AS datasources
  FROM {CATALOG}.{SCHEMA}.bridge_dashboard_dataset
  GROUP BY dashboard_id
) ds ON d.dashboard_id = ds.dashboard_id
WHERE d.lifecycle_state = 'ACTIVE'
""")
print("Created vw_dashboard_inventory")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.vw_dashboard_usage_timeseries AS
SELECT
  f.dashboard_id,
  DATE(f.access_ts)                 AS usage_date,
  COUNT(*)                          AS views,
  COUNT(DISTINCT f.user_id)         AS distinct_users,
  AVG(f.total_duration_ms)          AS avg_duration_ms,
  SUM(f.read_bytes)                 AS total_read_bytes
FROM {CATALOG}.{SCHEMA}.fact_dashboard_usage f
INNER JOIN {CATALOG}.{SCHEMA}.dim_dashboards d ON f.dashboard_id = d.dashboard_id
WHERE f.access_ts >= date_sub(current_date(), 180)
  AND d.lifecycle_state = 'ACTIVE'
GROUP BY f.dashboard_id, DATE(f.access_ts)
""")
print("Created vw_dashboard_usage_timeseries")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.vw_dashboard_lineage AS
SELECT
  tl.source_table_full_name       AS upstream_object,
  tl.source_type                  AS upstream_type,
  tl.entity_id                    AS downstream_dashboard_id,
  d.dashboard_name                AS downstream_dashboard_name,
  tl.entity_type                  AS downstream_type
FROM system.access.table_lineage tl
INNER JOIN {CATALOG}.{SCHEMA}.dim_dashboards d
  ON tl.entity_id = d.dashboard_id
WHERE tl.entity_type IN ('DASHBOARD_V3', 'DBSQL_DASHBOARD')
  AND tl.source_table_full_name IS NOT NULL
  AND d.lifecycle_state = 'ACTIVE'
""")
print("Created vw_dashboard_lineage")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.dashboard_similarity (
  dashboard_id_a        STRING COMMENT 'First dashboard ID',
  dashboard_name_a      STRING COMMENT 'First dashboard name',
  dashboard_id_b        STRING COMMENT 'Second dashboard ID',
  dashboard_name_b      STRING COMMENT 'Second dashboard name',
  dataset_similarity    DOUBLE COMMENT 'Jaccard similarity of upstream datasets (0-1)',
  column_similarity     DOUBLE COMMENT 'Jaccard similarity of qualified table.column refs (0-1)',
  widget_type_similarity DOUBLE COMMENT 'Jaccard similarity of widget types (0-1)',
  combined_similarity   DOUBLE COMMENT 'Weighted: 0.4*column + 0.4*dataset + 0.2*widget',
  shared_datasets       INT    COMMENT 'Number of shared upstream datasets',
  shared_columns        INT    COMMENT 'Number of shared qualified table.column references',
  shared_widget_types   STRING COMMENT 'Comma-separated shared widget types',
  top_shared_columns    STRING COMMENT 'Top 10 shared qualified column references'
) USING DELTA
COMMENT 'Pairwise similarity scores between dashboards'
""")
print("Created dashboard_similarity")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.vw_dashboard_similarity_ranked AS
SELECT *, ROW_NUMBER() OVER (PARTITION BY dashboard_id_a ORDER BY combined_similarity DESC) as similarity_rank
FROM (
  SELECT * FROM {CATALOG}.{SCHEMA}.dashboard_similarity
  UNION ALL
  SELECT dashboard_id_b, dashboard_name_b, dashboard_id_a, dashboard_name_a,
         dataset_similarity, column_similarity, widget_type_similarity,
         combined_similarity, shared_datasets, shared_columns, shared_widget_types,
         top_shared_columns
  FROM {CATALOG}.{SCHEMA}.dashboard_similarity
)
""")
print("Created vw_dashboard_similarity_ranked")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.vw_dashboard_similarity_top5 AS
SELECT * FROM {CATALOG}.{SCHEMA}.vw_dashboard_similarity_ranked
WHERE similarity_rank <= 5
""")
print("Created vw_dashboard_similarity_top5")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.vw_dashboard_clusters AS
SELECT
  dashboard_name_a AS dashboard_name,
  dashboard_id_a AS dashboard_id,
  COUNT(*) AS similar_dashboards,
  ROUND(AVG(combined_similarity), 3) AS avg_similarity,
  ROUND(MAX(combined_similarity), 3) AS max_similarity,
  CONCAT_WS(', ',
    SLICE(COLLECT_LIST(
      CONCAT(dashboard_name_b, ' (', CAST(ROUND(combined_similarity, 2) AS STRING), ')')
    ), 1, 3)
  ) AS top_similar
FROM {CATALOG}.{SCHEMA}.vw_dashboard_similarity_ranked
WHERE combined_similarity >= 0.2
GROUP BY dashboard_name_a, dashboard_id_a
ORDER BY similar_dashboards DESC
""")
print("Created vw_dashboard_clusters")

# COMMAND ----------

spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `account users`")
spark.sql(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `account users`")
spark.sql(f"GRANT SELECT ON SCHEMA {CATALOG}.{SCHEMA} TO `account users`")
print("Granted access to account users")

# COMMAND ----------

print(f"Setup complete: {CATALOG}.{SCHEMA}")
