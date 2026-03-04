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

dbutils.widgets.text("p_file_date", "2021-04-18")
v_file_date = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# MAGIC %run "../includes/configuration"

# COMMAND ----------

# MAGIC %run "../includes/common_functions"

# COMMAND ----------

drivers_df = spark.read.parquet(f"{processed_folder_path}/drivers") \
    .withColumnRenamed("number", "driver_number") \
    .withColumnRenamed("name", "driver_name") \
    .withColumnRenamed("nationality", "driver_nationality")

# COMMAND ----------

constructors_df = spark.read.parquet(f"{processed_folder_path}/constructors") \
    .withColumnRenamed("name", "team")

# COMMAND ----------

circuits_df = spark.read.parquet(f"{processed_folder_path}/circuits") \
    .withColumnRenamed("location", "circuit_location") 

# COMMAND ----------

races_df = spark.read.parquet(f"{processed_folder_path}/races") \
    .withColumnRenamed("name", "race_name") \
    .withColumnRenamed("race_timestamp", "race_date")

# COMMAND ----------


results_df = spark.read.parquet(f"{processed_folder_path}/results") \
    .filter(f"file_date = '{v_file_date}'") \
    .withColumnRenamed("time", "race_time") \
    .withColumnRenamed("race_id", "result_race_id") \
    .withColumnRenamed("file_date", "result_file_date") 

    

# COMMAND ----------

# MAGIC %md 
# MAGIC ####**Join circuits to races**

# COMMAND ----------

race_circuits_df = races_df.join(circuits_df, races_df.circuit_id == circuits_df.circuit_id, "inner") \
    .select(races_df.race_id, races_df.race_year, races_df.race_name, races_df.race_date, circuits_df.circuit_location)

# COMMAND ----------

# MAGIC %md 
# MAGIC ##### **Join results to all other dataframes**

# COMMAND ----------

race_results_df = results_df.join(race_circuits_df, results_df.result_race_id == race_circuits_df.race_id) \
    .join(drivers_df,results_df.driver_id == drivers_df.driver_id) \
    .join(constructors_df,results_df.constructor_id == constructors_df.constructor_id) 

# COMMAND ----------

race_results_df = results_df \
    .join(race_circuits_df, results_df.result_race_id == race_circuits_df.race_id) \
    .join(drivers_df, ["driver_id"]) \
    .join(constructors_df, ["constructor_id"]) \
    .drop("result_race_id")  # ✅ drop duplicate after join

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

# COMMAND ----------

# DBTITLE 1,Cell 19
final_df = race_results_df.select(
        "race_id", "race_year", "race_name", "race_date", 
        "circuit_location", "driver_name", "driver_number", 
        "driver_nationality", "team", "grid", "fastest_lap", 
        "race_time", "points", "position", "result_file_date") \
    .withColumn("created_date", current_timestamp()) \
    .withColumnRenamed("result_file_date", "file_date")

# COMMAND ----------

# DBTITLE 1,Cell 20
def overwrite_partition(input_df, db_name, table_name, partition_column):
    output_df = re_arrange_partition_column(input_df, partition_column)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode","dynamic")
    if (spark.catalog.tableExists(f"{db_name}.{table_name}")):
        output_df.write.mode("overwrite") \
            .option("overwriteSchema", "true") \
            .format("delta") \
            .saveAsTable(f"{db_name}.{table_name}")
    else:
        output_df.write.mode("overwrite") \
            .partitionBy(partition_column) \
            .format("delta") \
            .saveAsTable(f"{db_name}.{table_name}")

# COMMAND ----------

print(final_df.columns)

# COMMAND ----------

spark.sql("CREATE DATABASE IF NOT EXISTS f1_presentation")

# COMMAND ----------

spark.sql("SHOW DATABASES").show()

# COMMAND ----------

# In your setup/db_creation notebook
spark.sql("CREATE DATABASE IF NOT EXISTS f1_processed LOCATION 'abfss://processed@formula1dl06.dfs.core.windows.net/'")
spark.sql("CREATE DATABASE IF NOT EXISTS f1_presentation LOCATION 'abfss://presentation@formula1dl06.dfs.core.windows.net/'")

# COMMAND ----------

#final_df.write.mode("overwrite").parquet(f"{presentation_folder_path}/race_results")
overwrite_partition(final_df, "f1_presentation", "race_results", "race_id")


# COMMAND ----------


display(spark.read.table("f1_presentation.race_results"))

# COMMAND ----------

