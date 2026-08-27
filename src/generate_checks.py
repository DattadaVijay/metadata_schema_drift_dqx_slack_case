# Databricks notebook source
# MAGIC %pip install datacontract-cli[databricks] databricks-labs-dqx[datacontract] --quiet --no-cache-dir
# MAGIC dbutils.library.restartPython()
# COMMAND ----------
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
contract_path = dbutils.widgets.get("contract_path")

from databricks.labs.dqx.datacontract.contract_rules_generator import DataContractRulesGenerator
from databricks.labs.dqx.config import TableChecksStorageConfig
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

generator = DataContractRulesGenerator(WorkspaceClient())
contract_checks = generator.generate_rules_from_contract(
    contract_file=contract_path,
    contract_format="odcs",
    generate_predefined_rules=True,
    process_text_rules=False,
)

checks_by_table = {}
for c in contract_checks:
    checks_by_table.setdefault(c["user_metadata"]["schema"], []).append(c)

dq_engine = DQEngine(WorkspaceClient())
for table_name, table_checks in checks_by_table.items():
    dq_engine.save_checks(
        table_checks,
        config=TableChecksStorageConfig(
            location=f"{catalog}.{schema}.dqx_checks",
            run_config_name=table_name,
            mode="overwrite",
        ),
    )