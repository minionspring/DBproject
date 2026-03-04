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

display(dbutils.fs.ls("abfss://processed@formula1dl06.dfs.core.windows.net/"))

# COMMAND ----------

# MAGIC %run "../includes/configuration"

# COMMAND ----------

# MAGIC %md
# MAGIC ####**Aggregate functions demo**

# COMMAND ----------

# MAGIC %md 
# MAGIC ####Built-in Aggregate functions

# COMMAND ----------

race_results_df = spark.read.parquet(f"{presentation_folder_path}/race_results")

# COMMAND ----------

demo_df = race_results_df.filter("race_year=2020")

# COMMAND ----------

from pyspark.sql.functions import count, countDistinct, sum

# COMMAND ----------

demo_df.select(count("*")).show()

# COMMAND ----------

demo_df.select(countDistinct("race_name")).show()

# COMMAND ----------

demo_df.select(sum("points")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ###**Group By**

# COMMAND ----------

demo_df\
.groupBy("driver_name") \
.agg(sum("points"), countDistinct("race_name")) \
.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ####Window Functions

# COMMAND ----------

demo_df = race_results_df.filter("race_year in (2019, 2020)")
display(demo_df)

# COMMAND ----------

demo_grouped_df = demo_df\
    .groupBy("race_year", "driver_name") \
    .agg(sum("points").alias("total_points"), countDistinct("race_name").alias("number_of_races"))

display(demo_grouped_df)
print(type(demo_grouped_df))

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import desc, rank

driverRankSpec = Window.partitionBy("race_year").orderBy(desc("total_points")) 
print(type(demo_grouped_df))
demo_grouped_df.withColumn("rank", rank().over(driverRankSpec)).show()

# COMMAND ----------

