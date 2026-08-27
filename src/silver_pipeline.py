# Databricks notebook source
# MAGIC %pip install datacontract-cli[databricks] databricks-labs-dqx[datacontract] --quiet --no-cache-dir
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

from pyspark.sql.functions import col
from databricks.labs.dqx.config import InputConfig, OutputConfig, TableChecksStorageConfig
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

dq_engine = DQEngine(WorkspaceClient())

RUN_CONFIG_NAMES = {
    "source_customer": "source_customer",
    "source_orders": "source_orders",
}

WATERMARK_TABLES = {"source_orders"}

PRIMARY_KEYS = {
    "source_customer": ["id"],
    "source_orders": ["id"],
}

tables_to_load = [
    row["TableName"]
    for row in spark.table(f"{CATALOG}.control.config_load_table")
        .filter(col("LoadFlag") == "Yes").collect()
]

# COMMAND ----------

for table_name in tables_to_load:
    run_config_name = RUN_CONFIG_NAMES.get(table_name, table_name)
    primary_keys = PRIMARY_KEYS.get(table_name, ["id"])

    loaded_checks = dq_engine.load_checks(
        TableChecksStorageConfig(
            location=f"{CATALOG}.{SCHEMA}.dqx_checks",
            run_config_name=run_config_name,
        )
    )

    streaming_safe_checks = [
        c for c in loaded_checks
        if c.get("check", {}).get("function") != "is_unique"
    ]

    if table_name in WATERMARK_TABLES:
        print(f"{table_name}: incremental, streaming append")

        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=streaming_safe_checks,
            input_config=InputConfig(
                location=f"{CATALOG}.{SCHEMA}.bronze_{table_name}",
                format="delta",
                is_streaming=True,
                options={"readChangeFeed": "true"},
            ),
            output_config=OutputConfig(
                location=f"{CATALOG}.{SCHEMA}.silver_{table_name}",
                mode="append",
                options={"checkpointLocation": f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/{table_name}_valid"},
                trigger={"availableNow": True},
            ),
            quarantine_config=OutputConfig(
                location=f"{CATALOG}.{SCHEMA}.silver_{table_name}_quarantine",
                mode="append",
                options={"checkpointLocation": f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/{table_name}_quarantine"},
                trigger={"availableNow": True},
            ),
        )

    else:
        print(f"{table_name}: full-refresh, batch merge on {primary_keys}")

        silver_table = f"{CATALOG}.{SCHEMA}.silver_{table_name}"
        quarantine_table = f"{CATALOG}.{SCHEMA}.silver_{table_name}_quarantine"

        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {silver_table}
            AS SELECT * FROM {CATALOG}.{SCHEMA}.bronze_{table_name} WHERE 1=0
        """)
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {quarantine_table}
            AS SELECT * FROM {CATALOG}.{SCHEMA}.bronze_{table_name} WHERE 1=0
        """)

        bronze_df = spark.read.format("delta").table(f"{CATALOG}.{SCHEMA}.bronze_{table_name}")

        valid_df, invalid_df = dq_engine.apply_checks_by_metadata_and_split(bronze_df, streaming_safe_checks)

        if not invalid_df.isEmpty():
            invalid_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(quarantine_table)
            print(f"  quarantined invalid rows")

        if not valid_df.isEmpty():
            valid_df.createOrReplaceTempView(f"_merge_source_{table_name}")
            merge_condition = " AND ".join(f"t.{k} = s.{k}" for k in primary_keys)

            source_cols = valid_df.columns
            update_set = ", ".join(f"{c} = s.{c}" for c in source_cols)
            insert_cols = ", ".join(source_cols)
            insert_vals = ", ".join(f"s.{c}" for c in source_cols)

            spark.sql(f"""
                MERGE INTO {silver_table} AS t
                USING _merge_source_{table_name} AS s
                ON {merge_condition}
                WHEN MATCHED THEN UPDATE SET {update_set}
                WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
            """)
            print(f"  merged valid rows")
        else:
            print(f"  no valid rows to merge")

print("Silver processing complete for all tables.")