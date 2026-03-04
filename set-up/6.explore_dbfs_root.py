# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC **Explore DBFS Root**
# MAGIC 1. List all the folders in DBFS root
# MAGIC 2. Interact with DBFS File Broweser
# MAGIC 3. Upload file to DBFS Root

# COMMAND ----------

display(dbutils.fs.ls("/"))

# COMMAND ----------

