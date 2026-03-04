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

##Created header for dashboard
html = """<h1 style ="color:Black;text-align:center;font-family:Ariel">Report on Dominant Formula 1 Drivers </h1>"""
displayHTML(html)

# COMMAND ----------

from pyspark.sql.functions import sum, count, avg, col, rank
from pyspark.sql.window import Window

# Load from presentation layer
calculated_race_results = spark.read.parquet(f"{presentation_folder_path}/calculated_race_results")

# Window spec for ranking
window_spec = Window.orderBy(col("avg_points").desc())

# Aggregate and rank
v_dominant_drivers = calculated_race_results \
    .groupBy("driver_name") \
    .agg(count("*").alias("total_races"),
         sum("calculated_points").alias("total_points"),
         avg("calculated_points").alias("avg_points")) \
    .filter(col("total_races") >= 50) \
    .withColumn("driver_rank", rank().over(window_spec)) \
    .orderBy(col("avg_points").desc())


display(v_dominant_drivers)

# COMMAND ----------

# MAGIC %md
# MAGIC ###get the information for each drivers per year

# COMMAND ----------

from pyspark.sql.functions import sum, count, avg, col, rank
from pyspark.sql.window import Window

# Load from presentation layer
calculated_race_results = spark.read.parquet(f"{presentation_folder_path}/calculated_race_results")

# Window spec for ranking
window_spec = Window.orderBy(col("avg_points").desc())

# Step 1: Get dominant drivers (reusing previous logic)
v_dominant_drivers = calculated_race_results \
    .groupBy("driver_name") \
    .agg(count("*").alias("total_races"),
         sum("calculated_points").alias("total_points"),
         avg("calculated_points").alias("avg_points")) \
    .filter(col("total_races") >= 50) \
    .withColumn("driver_rank", rank().over(window_spec))

# Step 2: Filter to top 10 ranked drivers
top_10_drivers = v_dominant_drivers.filter(col("driver_rank") <= 10) \
    .select("driver_name")

# Step 3: Aggregate by race_year for only those top 10 drivers
v_dominant_drivers_by_year = calculated_race_results \
    .join(top_10_drivers, on="driver_name", how="inner") \
    .groupBy("race_year", "driver_name") \
    .agg(count("*").alias("total_races"),
         sum("calculated_points").alias("total_points"),
         avg("calculated_points").alias("avg_points")) \
    .orderBy(col("race_year"), col("avg_points").desc())

display(v_dominant_drivers_by_year)