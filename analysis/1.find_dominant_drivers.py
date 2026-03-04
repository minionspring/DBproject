# Databricks notebook source
client_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-id")
tenant_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-tenant-id")
client_secret = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-secret")

# COMMAND ----------

storage_account_name = "formula1dl06"

configs = {
    f"fs.azure.account.auth.type.{storage_account_name}.dfs.core.windows.net": "OAuth",
    f"fs.azure.account.oauth.provider.type.{storage_account_name}.dfs.core.windows.net": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    f"fs.azure.account.oauth2.client.id.{storage_account_name}.dfs.core.windows.net": client_id,
    f"fs.azure.account.oauth2.client.secret.{storage_account_name}.dfs.core.windows.net": client_secret,
    f"fs.azure.account.oauth2.client.endpoint.{storage_account_name}.dfs.core.windows.net": f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
}

# COMMAND ----------

# Set Spark configurations for direct access to ADLS
for key, value in configs.items():
    spark.conf.set(key, value)

print("Spark configurations set successfully for direct ADLS access")

# COMMAND ----------

dbutils.fs.ls("abfss://processed@formula1dl06.dfs.core.windows.net/")

# COMMAND ----------

# MAGIC %run "../includes/configuration"

# COMMAND ----------

from pyspark.sql.functions import sum, count, avg, col

# Load from presentation layer
calculated_race_results = spark.read.parquet(f"{presentation_folder_path}/calculated_race_results")

# Aggregate
dominant_drivers = calculated_race_results \
    .filter((col("race_year") >= 2011) & (col("race_year") <= 2020)) \
    .groupBy("driver_name") \
    .agg(count('*').alias("total_races"),
         sum("calculated_points").alias("total_points"),
         avg("calculated_points").alias("avg_points")) \
    .filter(col("total_races") >= 50) \
    .orderBy(col("avg_points").desc())

display(dominant_drivers)