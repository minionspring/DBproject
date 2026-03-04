# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC **Access Azure Data Lake Uisng Cluster Scoped Credentials**
# MAGIC 1. Set the spark Config fs.azure.account.key in the cluster
# MAGIC 2. List files from demo container
# MAGIC 3. Read data from circuits.csv file

# COMMAND ----------

display(dbutils.fs.ls("abfss://demo@formula1dl06.dfs.core.windows.net"))

# COMMAND ----------

