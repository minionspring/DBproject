# Databricks notebook source
# MAGIC %md
# MAGIC **Ingest results.json file**
# MAGIC (Single Json)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 1 - Read the json file using the spark dataframe reader

# COMMAND ----------

client_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-id")
tenant_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-tenant-id")
client_secret = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-secret")

# COMMAND ----------

# DBTITLE 1,Cell 4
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

# Access ADLS directly without mounting
display(dbutils.fs.ls("abfss://raw@formula1dl06.dfs.core.windows.net/"))

# COMMAND ----------

spark.read.json("abfss://raw@formula1dl06.dfs.core.windows.net/2021-03-28/results.json") \
    .createOrReplaceTempView("results_cutover")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT raceId, COUNT(1)
# MAGIC FROM results_cutover
# MAGIC GROUP BY raceId
# MAGIC ORDER BY raceId DESC;

# COMMAND ----------

dbutils.widgets.text("p_data_source", "")
v_data_source = dbutils.widgets.get("p_data_source")

# COMMAND ----------

dbutils.widgets.text("p_file_date", "2021-03-28")
v_file_date = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# MAGIC %run "../includes/configuration"

# COMMAND ----------

# MAGIC %run "../includes/common_functions"

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, DateType    

# COMMAND ----------

results_schema = StructType(fields=[StructField("resultId", IntegerType(), False),
                                      StructField("raceId", IntegerType(), True),
                                      StructField("driverId", IntegerType(), True),
                                      StructField("constructorId", IntegerType(), True),
                                      StructField("number", IntegerType(), True),
                                      StructField("grid", IntegerType(), True),
                                      StructField("position", IntegerType(), True),
                                      StructField("positionText", StringType(), True),
                                      StructField("positionOrder", IntegerType(), True),
                                      StructField("points", DoubleType(), True),
                                      StructField("laps", IntegerType(), True),
                                      StructField("time", StringType(), True),
                                      StructField("milliseconds", IntegerType(), True),
                                      StructField("fastestLap", IntegerType(), True),
                                      StructField("rank", IntegerType(), True),
                                      StructField("fastestLapTime", StringType(), True),
                                      StructField("fastestLapSpeed", DoubleType(), True),
                                      StructField("statusId", IntegerType(), True)])


# COMMAND ----------

# Read data throgh DDL from ADLS directly
results_df = spark.read \
    .schema(results_schema) \
    .json(f"{raw_folder_path}/{v_file_date}/results.json")

# COMMAND ----------

results_with_ingestion_date_df = add_ingestion_date(results_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ####Drop unwanted columns from the dataframe

# COMMAND ----------

from pyspark.sql.functions import col, lit

# COMMAND ----------


results_final_df = results_with_ingestion_date_df.drop(col("statusId"))


# COMMAND ----------

# MAGIC %md
# MAGIC ###Rename columns and add ingestion date

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

# COMMAND ----------

results_final_df = results_with_ingestion_date_df.withColumnRenamed("resultId", "result_id") \
                                    .withColumnRenamed("raceId", "race_id") \
                                    .withColumnRenamed("driverId", "driver_id") \
                                    .withColumnRenamed("constructorId", "constructor_id") \
                                    .withColumnRenamed("positionText", "position_text") \
                                    .withColumnRenamed("positionOrder", "position_order") \
                                    .withColumnRenamed("fastestLap", "fastest_lap") \
                                    .withColumnRenamed("fastestLapTime", "fastest_lap_time") \
                                    .withColumnRenamed("fastestLapSpeed", "fastest_lap_speed") \
                                    .withColumn("data_source", lit(v_data_source)) \
                                    .withColumn("file_date", lit(v_file_date))

                            

# COMMAND ----------

display(results_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write output to processed container in parquet file

# COMMAND ----------

#for race_id_list in results_final_df.select("race_id").distinct().collect():
 # print(race_id_list.race_id  )

# COMMAND ----------

#results_final_df.write.mode("append").partitionBy("race_id").parquet(f"{processed_folder_path}/results")


# COMMAND ----------



# COMMAND ----------

print(results_final_df.schema.names)

# COMMAND ----------



output_df = re_arrange_partition_column(results_final_df, 'race_id')

# COMMAND ----------

display(results_final_df)

# COMMAND ----------

#Method 2
spark.conf.set("spark.sql.sources.partitionOverwriteMode","dynamic")

# COMMAND ----------

# DBTITLE 1,Untitled
results_final_df = results_final_df.select ("race_id", "driver_id", "constructor_id", "number", "grid", "position", "position_text", "position_order", "points","laps", "time", "milliseconds", "fastest_lap", "rank", "fastest_lap_time", "fastest_lap_speed", "data_source", "file_date", "ingestion_date")

# COMMAND ----------

if (spark.catalog.tableExists("processes_folder_path.results")):
  results_final_df.write.mode("overwrite").insertInto("processed_folder_path.results")
else:
  results_final_df.write.mode("overwrite").partitionBy("race_id").parquet(f"{processed_folder_path}/results")

# COMMAND ----------

# DBTITLE 1,Cell 35
output_df = re_arrange_partition_column(results_final_df, 'race_id')
spark.conf.set("spark.sql.sources.partitionOverwriteMode","dynamic")
if (spark.catalog.tableExists("f1_processed.results")):
  output_df.write.mode("overwrite").insertInto("f1_processed.results")
else:
  output_df.write.mode("overwrite").partitionBy("race_id").parquet(f"{processed_folder_path}/results")

# COMMAND ----------

display(results_final_df)

# COMMAND ----------

dbutils.notebook.exit("Success")