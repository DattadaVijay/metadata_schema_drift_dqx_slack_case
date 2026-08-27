# Databricks notebook source

tables_df = spark.table("kpmg_demo.control.config_load_table").filter("LoadFlag = 'Yes'")
table_list = [row["TableName"] for row in tables_df.collect()]

dbutils.jobs.taskValues.set(key="tables_to_load", value=table_list)