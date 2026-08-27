# Databricks notebook source

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
SLACK_WEBHOOK_URL = dbutils.widgets.get("slack_webhook_url")

import requests

try:
    customer_q = spark.table(f"{CATALOG}.{SCHEMA}.silver_source_customer_quarantine").count()
except Exception:
    customer_q = 0

try:
    orders_q = spark.table(f"{CATALOG}.{SCHEMA}.silver_source_orders_quarantine").count()
except Exception:
    orders_q = 0

try:
    schema_drift_q = spark.table(f"{CATALOG}.control.quarantine_log").count()
except Exception:
    schema_drift_q = 0

total_quarantined = customer_q + orders_q + schema_drift_q

print(f"Quarantine counts -> customer: {customer_q}, orders: {orders_q}, schema_drift: {schema_drift_q}, total: {total_quarantined}")

if total_quarantined > 0:
    message = {
        "text": (
            f":rotating_light: *KPMG Pipeline Quarantine Alert*\n"
            f"Total quarantined records: *{total_quarantined}*\n"
            f"- Customer DQ quarantine: {customer_q}\n"
            f"- Orders DQ quarantine: {orders_q}\n"
            f"- Schema drift quarantine: {schema_drift_q}\n"
            f"Check `{CATALOG}.{SCHEMA}` quarantine tables for details."
        )
    }
    response = requests.post(SLACK_WEBHOOK_URL, json=message)
    response.raise_for_status()
    print("Slack alert sent.")
else:
    print("No quarantined records, no alert sent.")