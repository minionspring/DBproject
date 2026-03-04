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

from pyspark.sql.functions import col

# Load as Spark DataFrames
results_df      = spark.read.parquet(f"{processed_folder_path}/results")
drivers_df      = spark.read.parquet(f"{processed_folder_path}/drivers")
constructors_df = spark.read.parquet(f"{processed_folder_path}/constructors")
races_df        = spark.read.parquet(f"{processed_folder_path}/races")

# Rename name columns to avoid ambiguity
drivers_df      = drivers_df.withColumnRenamed("name", "driver_name")
constructors_df = constructors_df.withColumnRenamed("name", "team_name")

# Join and select
calculated_race_results = results_df \
    .join(drivers_df, "driver_id") \
    .join(constructors_df, "constructor_id") \
    .join(races_df, "race_id") \
    .select("race_year", "team_name", "driver_name", "position", "points",
            (11 - col("position")).alias("calculated_points"))  \
    .filter(col("position") <= 10) 


# COMMAND ----------

display(calculated_race_results)

# COMMAND ----------

# Write to presentation folder as parquet
calculated_race_results.write.mode("overwrite").parquet(f"{presentation_folder_path}/calculated_race_results")

# COMMAND ----------

