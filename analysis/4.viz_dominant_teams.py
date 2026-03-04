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

html = """<h1 style="color:Black;text-align:center;font-family:Ariel">Report on Dominant Formula 1 Teams</h1>"""
displayHTML(html)

# COMMAND ----------

from pyspark.sql.functions import sum, count, avg, col, rank
from pyspark.sql.window import Window

# Window spec for ranking
window_spec = Window.orderBy(col("avg_points").desc())

# Create temp view equivalent - dominant teams
v_dominant_teams = calculated_race_results \
    .groupBy("team_name") \
    .agg(count("*").alias("total_races"),
         sum("calculated_points").alias("total_points"),
         avg("calculated_points").alias("avg_points")) \
    .filter(col("total_races") > 100) \
    .withColumn("team_rank", rank().over(window_spec)) \
    .orderBy(col("avg_points").desc())

# Register as temp view (equivalent to CREATE OR REPLACE TEMP VIEW)
v_dominant_teams.createOrReplaceTempView("dominant_teams")

display(v_dominant_teams)

# COMMAND ----------

# Step 1: Filter to top 10 ranked teams
top_10_teams = v_dominant_teams.filter(col("team_rank") <= 10) \
    .select("team_name")

# Step 2: Aggregate by race_year for only those top 10 teams
v_dominant_teams_by_year = calculated_race_results \
    .join(top_10_teams, on="team_name", how="inner") \
    .groupBy("race_year", "team_name") \
    .agg(count("*").alias("total_races"),
         sum("calculated_points").alias("total_points"),
         avg("calculated_points").alias("avg_points")) \
    .orderBy(col("race_year"), col("avg_points").desc())

display(v_dominant_teams_by_year)