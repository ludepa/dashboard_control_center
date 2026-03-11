# Databricks notebook source
# MAGIC %md
# MAGIC # Dashboard Governance - Load Dashboards
# MAGIC Enumerates all Lakeview dashboards via API and loads into dim_dashboards.
# MAGIC Enriches created_by/updated_by from audit logs.

# COMMAND ----------

dbutils.widgets.text("catalog", "dashboard_governance")
dbutils.widgets.text("schema", "reporting")
dbutils.widgets.text("warehouse_id", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")

print(f"Catalog: {CATALOG}, Schema: {SCHEMA}, Warehouse: {WAREHOUSE_ID}")

# COMMAND ----------

import json
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
host = w.config.host.rstrip("/")
if not host.startswith("https://"):
    host = f"https://{host}"

print(f"Host: {host}")

# COMMAND ----------

def api_get(path, params=None):
    """Make authenticated GET request using SDK's API client."""
    resp = w.api_client.do("GET", path, query=params)
    return resp

print("Enumerating all Lakeview dashboards...")
dashboards = []
page_token = None
page = 0
while True:
    page += 1
    params = {"page_size": "100"}
    if page_token:
        params["page_token"] = page_token
    data = api_get("/api/2.0/lakeview/dashboards", params=params)
    batch = data.get("dashboards", [])
    dashboards.extend(batch)
    print(f"  Page {page}: fetched {len(batch)} dashboards (total: {len(dashboards)})")
    page_token = data.get("next_page_token")
    if not page_token or not batch:
        break

print(f"Total dashboards found: {len(dashboards)}")

# COMMAND ----------

if not dashboards:
    dbutils.notebook.exit("No dashboards found.")

workspace_url = host.rstrip("/")

# Truncate existing data
spark.sql(f"TRUNCATE TABLE {CATALOG}.{SCHEMA}.dim_dashboards")

# Build rows for insertion
rows = []
for d in dashboards:
    did = d.get("dashboard_id", "")
    dname = d.get("display_name", "").replace("'", "''")
    path = d.get("path", "").replace("'", "''")
    url = f"{workspace_url}/dashboardsv3/{did}"
    state = d.get("lifecycle_state", "")
    owner = d.get("parent_path", "").split("/")[-1] if d.get("parent_path") else ""
    created_ts = d.get("create_time", "")
    updated_ts = d.get("update_time", "") or created_ts
    serialized = d.get("serialized_dashboard", "").replace("'", "''")
    if len(serialized) > 10000:
        serialized = serialized[:10000]

    rows.append(
        f"('{did}', '{dname}', '{path}', '{url}', '{state}', "
        f"'', "
        f"CASE WHEN '{created_ts}' = '' THEN NULL ELSE TO_TIMESTAMP('{created_ts}') END, "
        f"'', "
        f"CASE WHEN '{updated_ts}' = '' THEN NULL ELSE TO_TIMESTAMP('{updated_ts}') END, "
        f"'{owner}', 'UNKNOWN', '{serialized}')"
    )

# Insert in batches of 50
batch_size = 50
total_inserted = 0
for i in range(0, len(rows), batch_size):
    batch = rows[i:i + batch_size]
    sql = f"""INSERT INTO {CATALOG}.{SCHEMA}.dim_dashboards
    (dashboard_id, dashboard_name, workspace_path, dashboard_url, lifecycle_state,
     created_by, created_timestamp, updated_by, updated_timestamp, owner_user_name,
     publish_status, serialized_dashboard)
    VALUES {', '.join(batch)}"""
    try:
        spark.sql(sql)
        total_inserted += len(batch)
        print(f"  Inserted batch {i // batch_size + 1}: {len(batch)} rows (total: {total_inserted})")
    except Exception as e:
        print(f"  WARNING: Batch {i // batch_size + 1} failed: {e}")
        for j, v in enumerate(batch):
            try:
                spark.sql(f"""INSERT INTO {CATALOG}.{SCHEMA}.dim_dashboards
                (dashboard_id, dashboard_name, workspace_path, dashboard_url, lifecycle_state,
                 created_by, created_timestamp, updated_by, updated_timestamp, owner_user_name,
                 publish_status, serialized_dashboard) VALUES {v}""")
                total_inserted += 1
            except Exception as e2:
                print(f"    Skipped: {e2}")

print(f"Loaded {total_inserted} dashboards")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enrich created_by / updated_by from audit logs

# COMMAND ----------

spark.sql(f"""
    MERGE INTO {CATALOG}.{SCHEMA}.dim_dashboards d
    USING (
      SELECT request_params['dashboard_id'] as dashboard_id,
             FIRST(user_identity.email) as created_by_email
      FROM system.access.audit
      WHERE service_name = 'dashboards' AND action_name = 'createDashboard'
      AND request_params['dashboard_id'] IS NOT NULL
      GROUP BY 1
    ) a ON d.dashboard_id = a.dashboard_id
    WHEN MATCHED THEN UPDATE SET d.created_by = a.created_by_email
""")
print("Enriched created_by from createDashboard events")

# COMMAND ----------

spark.sql(f"""
    MERGE INTO {CATALOG}.{SCHEMA}.dim_dashboards d
    USING (
      SELECT dashboard_id, email as updated_by_email FROM (
        SELECT request_params['dashboard_id'] as dashboard_id,
               user_identity.email as email,
               ROW_NUMBER() OVER (PARTITION BY request_params['dashboard_id'] ORDER BY event_time DESC) as rn
        FROM system.access.audit
        WHERE service_name = 'dashboards' AND action_name = 'updateDashboard'
        AND request_params['dashboard_id'] IS NOT NULL
      ) WHERE rn = 1
    ) a ON d.dashboard_id = a.dashboard_id
    WHEN MATCHED THEN UPDATE SET d.updated_by = a.updated_by_email
""")
print("Enriched updated_by from updateDashboard events")

# COMMAND ----------

spark.sql(f"""
    MERGE INTO {CATALOG}.{SCHEMA}.dim_dashboards d
    USING (
      SELECT dashboard_id, email as fallback_creator FROM (
        SELECT request_params['dashboard_id'] as dashboard_id,
               user_identity.email as email,
               ROW_NUMBER() OVER (PARTITION BY request_params['dashboard_id'] ORDER BY event_time ASC) as rn
        FROM system.access.audit
        WHERE service_name = 'dashboards'
        AND action_name IN ('updateDashboard', 'publishDashboard')
        AND request_params['dashboard_id'] IS NOT NULL
      ) WHERE rn = 1
    ) a ON d.dashboard_id = a.dashboard_id AND (d.created_by IS NULL OR d.created_by = '')
    WHEN MATCHED THEN UPDATE SET d.created_by = a.fallback_creator
""")
print("Backfilled created_by from earliest update/publish events")

# COMMAND ----------

result = spark.sql(f"SELECT COUNT(*) as cnt FROM {CATALOG}.{SCHEMA}.dim_dashboards").collect()
print(f"Verification: {result[0]['cnt']} rows in dim_dashboards")
