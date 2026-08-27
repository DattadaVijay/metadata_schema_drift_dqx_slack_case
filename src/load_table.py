# Databricks notebook source
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("contract_path", "")

table_name = dbutils.widgets.get("table_name")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
contract_path = dbutils.widgets.get("contract_path")

FOREIGN_CATALOG = "conn_kpmg_azuresql_catalog"
FOREIGN_SCHEMA = "dbo"

# Tables with a genuine incrementing column support incremental append.
# Tables without one are full-refresh snapshots.
WATERMARK_COLUMNS = {
    "source_customer": None,
    "source_orders": "order_date",
}

bronze_table = f"{CATALOG}.{SCHEMA}.bronze_{table_name}"
# COMMAND ----------
import yaml
from pyspark.sql.functions import col, max as spark_max, when, lit

with open(contract_path) as f:
    contract_docs = list(yaml.safe_load_all(f))

# Find the schema entry across all documents that matches table_name
contract_for_table = next(
    (d, schema)
    for d in contract_docs
    for schema in d.get("schema", [])
    if schema.get("name") == table_name
)
contract_doc, schema_entry = contract_for_table
contract_columns = {p["name"] for p in schema_entry["properties"]}
# COMMAND ----------
config_df = spark.table(f"{CATALOG}.control.config_load_table")
config_row = config_df.filter(col("TableName") == table_name).first()
watermark_col = WATERMARK_COLUMNS.get(table_name)

source_df = spark.table(f"{FOREIGN_CATALOG}.{FOREIGN_SCHEMA}.{table_name}")
current_columns = set(source_df.columns)
# COMMAND ----------
# Schema reconciliation against the data contract. This is a structural
# check, not a row-level one: a column being added or removed applies to
# the whole table, not individual rows, so it's handled here, before any
# row streams through, rather than as a per-row DQX check downstream.

schema_drifted = current_columns != contract_columns

if schema_drifted:
    missing_columns = contract_columns - current_columns
    new_columns = current_columns - contract_columns
    safe_columns = sorted(contract_columns & current_columns)

    print(f"{table_name}: SCHEMA DRIFT detected")
    print(f"  missing from source (in contract, dropped from source): {sorted(missing_columns)}")
    print(f"  new in source (not in contract): {sorted(new_columns)}")
    print(f"  loading only contract-approved columns still present: {safe_columns}")

    load_df = source_df.select(*safe_columns) if safe_columns else None

    spark.sql(f"""
        INSERT INTO {CATALOG}.control.quarantine_log
        SELECT
            '{table_name}' AS TableName,
            'Schema drift: contract vs live source mismatch' AS IssueDetected,
            '{",".join(sorted(contract_columns))}' AS ExpectedSchema,
            '{",".join(sorted(current_columns))}' AS ActualSchema,
            current_timestamp() AS DetectedAt
    """)
else:
    load_df = source_df
# COMMAND ----------
if load_df is None:
    print(f"{table_name}: no usable columns after reconciliation, skipping load this run")

elif watermark_col is None or watermark_col not in load_df.columns:
    # Full-refresh table, or its watermark column itself got dropped:
    # overwrite bronze with the reconciled column set.
    (load_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(bronze_table))
    print(f"{table_name}: overwrite, {load_df.count()} rows, columns={load_df.columns}")

else:
    last_watermark = config_row["LastLoadTimestamp"]
    new_rows = load_df if last_watermark is None else load_df.filter(col(watermark_col) > last_watermark)

    (new_rows.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(bronze_table))
    print(f"{table_name}: incremental append, {new_rows.count()} new rows")

    max_watermark = new_rows.agg(spark_max(watermark_col)).collect()[0][0]
    if max_watermark is not None:
        (config_df
            .withColumn(
                "LastLoadTimestamp",
                when(col("TableName") == table_name, lit(max_watermark)).otherwise(col("LastLoadTimestamp"))
            )
            .write.mode("overwrite").saveAsTable(f"{CATALOG}.control.config_load_table"))
# COMMAND ----------
spark.sql(f"ALTER TABLE {bronze_table} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")