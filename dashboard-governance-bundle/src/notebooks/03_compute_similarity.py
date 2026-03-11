# Databricks notebook source
# MAGIC %md
# MAGIC # Dashboard Similarity Engine
# MAGIC Computes pairwise similarity between dashboards based on:
# MAGIC 1. Shared datasets (from table lineage)
# MAGIC 2. Shared qualified columns (from system.access.column_lineage)
# MAGIC 3. Widget type similarity (from serialized_dashboard JSON)

# COMMAND ----------

dbutils.widgets.text("catalog", "dashboard_governance")
dbutils.widgets.text("schema", "reporting")
dbutils.widgets.text("warehouse_id", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

print(f"Catalog: {CATALOG}, Schema: {SCHEMA}")

# COMMAND ----------

import json
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

def api_get(path, params=None):
    """Make authenticated GET request using SDK's API client."""
    return w.api_client.do("GET", path, query=params)

# COMMAND ----------

print("Listing all dashboards...")
dashboard_list = []
page_token = None
while True:
    params = {"page_size": "100"}
    if page_token:
        params["page_token"] = page_token
    data = api_get("/api/2.0/lakeview/dashboards", params=params)
    batch = data.get("dashboards", [])
    dashboard_list.extend(batch)
    page_token = data.get("next_page_token")
    if not page_token or not batch:
        break

active_list = [d for d in dashboard_list if d.get("lifecycle_state") == "ACTIVE"]
print(f"Found {len(dashboard_list)} dashboards ({len(active_list)} active)")

# COMMAND ----------

print("Fetching serialized content (parallel)...")
results = []
total = len(active_list)

def fetch_one(d):
    try:
        detail = api_get(f"/api/2.0/lakeview/dashboards/{d['dashboard_id']}")
        return detail
    except Exception:
        return None

with ThreadPoolExecutor(max_workers=10) as executor:
    futures = {executor.submit(fetch_one, d): d for d in active_list}
    done = 0
    for future in as_completed(futures):
        done += 1
        result = future.result()
        if result and result.get("serialized_dashboard"):
            results.append(result)
        if done % 50 == 0:
            print(f"  Fetched {done}/{total}...")

print(f"Got content for {len(results)} dashboards")

# COMMAND ----------

def extract_widget_types(serialized_dashboard_str):
    widget_types = set()
    try:
        dash = json.loads(serialized_dashboard_str) if isinstance(serialized_dashboard_str, str) else serialized_dashboard_str
    except (json.JSONDecodeError, TypeError):
        return widget_types
    for page in dash.get("pages", []):
        for item in page.get("layout", []):
            widget = item.get("widget", {})
            spec = widget.get("spec", {})
            wtype = spec.get("widgetType", "")
            if wtype:
                widget_types.add(wtype)
    return widget_types

print("Extracting widget types...")
widget_features = {}
name_map = {}
for d in results:
    did = d["dashboard_id"]
    name_map[did] = d.get("display_name", "")
    widget_features[did] = extract_widget_types(d.get("serialized_dashboard", ""))

print(f"Dashboards with widgets: {sum(1 for wt in widget_features.values() if wt)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fetch qualified column references from column lineage

# COMMAND ----------

column_df = spark.sql(f"""
    SELECT
        entity_id AS dashboard_id,
        CONCAT_WS('|', COLLECT_SET(CONCAT(source_table_full_name, '.', source_column_name))) AS qualified_columns
    FROM system.access.column_lineage
    WHERE entity_type = 'DASHBOARD_V3'
      AND source_table_full_name IS NOT NULL
      AND source_column_name IS NOT NULL
      AND entity_id IN (
          SELECT dashboard_id FROM {CATALOG}.{SCHEMA}.dim_dashboards
          WHERE lifecycle_state = 'ACTIVE'
      )
    GROUP BY entity_id
""")

column_map = defaultdict(set)
for r in column_df.collect():
    did = r["dashboard_id"]
    cols_str = r["qualified_columns"]
    if cols_str:
        column_map[did] = set(cols_str.split("|"))

print(f"Dashboards with column lineage: {len(column_map)}")
print(f"Total unique qualified column references: {sum(len(v) for v in column_map.values())}")

# COMMAND ----------

dataset_df = spark.sql(f"""
    SELECT dashboard_id, COLLECT_SET(dataset_full_name) as datasets
    FROM {CATALOG}.{SCHEMA}.bridge_dashboard_dataset
    GROUP BY dashboard_id
""")

dataset_map = {}
for r in dataset_df.collect():
    did = r["dashboard_id"]
    dataset_map[did] = set(r["datasets"])

print(f"Dashboards with lineage data: {len(dataset_map)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compute pairwise similarity

# COMMAND ----------

def jaccard_similarity(set_a, set_b):
    if not set_a and not set_b:
        return 0.0
    intersection = len(set_a & set_b)
    union = len(set_a | set_b)
    return intersection / union if union > 0 else 0.0

all_ids = set(widget_features.keys()) | set(column_map.keys()) | set(dataset_map.keys())
active_ids = {d["dashboard_id"] for d in active_list}
dashboard_ids = sorted(all_ids & active_ids)

similarities = []
for i, id_a in enumerate(dashboard_ids):
    for j in range(i + 1, len(dashboard_ids)):
        id_b = dashboard_ids[j]
        wt_a = widget_features.get(id_a, set())
        wt_b = widget_features.get(id_b, set())
        widget_sim = jaccard_similarity(wt_a, wt_b)

        col_a = column_map.get(id_a, set())
        col_b = column_map.get(id_b, set())
        column_sim = jaccard_similarity(col_a, col_b)

        ds_a = dataset_map.get(id_a, set())
        ds_b = dataset_map.get(id_b, set())
        dataset_sim = jaccard_similarity(ds_a, ds_b)

        combined = (0.4 * column_sim) + (0.4 * dataset_sim) + (0.2 * widget_sim)

        if combined > 0.05:
            name_a = name_map.get(id_a, "")
            name_b = name_map.get(id_b, "")
            shared_cols = col_a & col_b
            similarities.append((
                id_a, name_a, id_b, name_b,
                round(dataset_sim, 4), round(column_sim, 4),
                round(widget_sim, 4), round(combined, 4),
                len(ds_a & ds_b), len(shared_cols),
                ",".join(wt_a & wt_b),
                ",".join(sorted(shared_cols)[:10])
            ))

similarities.sort(key=lambda x: x[7], reverse=True)
print(f"Total pairs with similarity > 0.05: {len(similarities)}")
for s in similarities[:5]:
    print(f"  {s[1][:30]:30s} <-> {s[3][:30]:30s} = {s[7]:.3f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write results to similarity table

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

sim_schema = StructType([
    StructField("dashboard_id_a", StringType()),
    StructField("dashboard_name_a", StringType()),
    StructField("dashboard_id_b", StringType()),
    StructField("dashboard_name_b", StringType()),
    StructField("dataset_similarity", DoubleType()),
    StructField("column_similarity", DoubleType()),
    StructField("widget_type_similarity", DoubleType()),
    StructField("combined_similarity", DoubleType()),
    StructField("shared_datasets", IntegerType()),
    StructField("shared_columns", IntegerType()),
    StructField("shared_widget_types", StringType()),
    StructField("top_shared_columns", StringType()),
])

sim_df = spark.createDataFrame(similarities, schema=sim_schema)
sim_df.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.dashboard_similarity")

print(f"Wrote {sim_df.count()} similarity pairs to {CATALOG}.{SCHEMA}.dashboard_similarity")

# COMMAND ----------

# Grant access
spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.{SCHEMA}.dashboard_similarity TO `account users`")
print("Granted SELECT to account users")
