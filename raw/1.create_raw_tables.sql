-- Databricks notebook source
-- MAGIC %python
-- MAGIC client_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-id")
-- MAGIC tenant_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-tenant-id")
-- MAGIC client_secret = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-secret")

-- COMMAND ----------

-- MAGIC %python
-- MAGIC storage_account_name = "formula1dl06"
-- MAGIC
-- MAGIC configs = {
-- MAGIC     f"fs.azure.account.auth.type.{storage_account_name}.dfs.core.windows.net": "OAuth",
-- MAGIC     f"fs.azure.account.oauth.provider.type.{storage_account_name}.dfs.core.windows.net": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
-- MAGIC     f"fs.azure.account.oauth2.client.id.{storage_account_name}.dfs.core.windows.net": client_id,
-- MAGIC     f"fs.azure.account.oauth2.client.secret.{storage_account_name}.dfs.core.windows.net": client_secret,
-- MAGIC     f"fs.azure.account.oauth2.client.endpoint.{storage_account_name}.dfs.core.windows.net": f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
-- MAGIC }

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Set Spark configurations for direct access to ADLS
-- MAGIC for key, value in configs.items():
-- MAGIC     spark.conf.set(key, value)
-- MAGIC
-- MAGIC print("Spark configurations set successfully for direct ADLS access")

-- COMMAND ----------

-- MAGIC %python
-- MAGIC #Access ADLS directly without mounting
-- MAGIC display(dbutils.fs.ls("abfss://raw@formula1dl06.dfs.core.windows.net/"))

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(dbutils.fs.ls("abfss://raw@formula1dl06.dfs.core.windows.net/circuits.csv"))

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.conf.set(
-- MAGIC     "fs.azure.account.key.formula1dl06.dfs.core.windows.net",
-- MAGIC     "<STORAGE_KEY_PLACEHOLDER>"
-- MAGIC )
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Cell 1
CREATE DATABASE IF NOT EXISTS f1_raw;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create circuits table

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC # Step 1 - Set storage access
-- MAGIC spark.conf.set(
-- MAGIC     "fs.azure.account.key.formula1dl06.dfs.core.windows.net",
-- MAGIC     "<STORAGE_KEY_PLACEHOLDER>"
-- MAGIC )
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.circuits")
-- MAGIC # Step 2 - Read csv from your location
-- MAGIC circuits_df = spark.read.csv("abfss://raw@formula1dl06.dfs.core.windows.net/circuits.csv")
-- MAGIC
-- MAGIC # Step 3 - Verify data loaded correctly
-- MAGIC df.show()
-- MAGIC df.printSchema()

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Step 4 - Write as a managed Delta table in catalogue
-- MAGIC df.write.mode("overwrite").format("delta").saveAsTable("f1_raw.circuits")

-- COMMAND ----------

select * from f1_raw.circuits;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ##Create races table

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC # Step 1 - Set storage access
-- MAGIC spark.conf.set(
-- MAGIC     "fs.azure.account.key.formula1dl06.dfs.core.windows.net",
-- MAGIC     "<STORAGE_KEY_PLACEHOLDER>"
-- MAGIC )
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.races")
-- MAGIC # Step 2 - Read races CSV from raw layer
-- MAGIC races_df = spark.read \
-- MAGIC     .option("header", "true") \
-- MAGIC     .option("inferSchema", "true") \
-- MAGIC     .csv("abfss://raw@formula1dl06.dfs.core.windows.net/races.csv")
-- MAGIC
-- MAGIC # Step 4 - Verify races
-- MAGIC print("=== Races ===")
-- MAGIC races_df.show()
-- MAGIC races_df.printSchema()
-- MAGIC
-- MAGIC # Step 5- Save as Delta managed tables
-- MAGIC spark.sql("CREATE DATABASE IF NOT EXISTS f1_raw")
-- MAGIC
-- MAGIC races_df.write.mode("overwrite").format("delta").saveAsTable("f1_raw.races")

-- COMMAND ----------

select * from f1_raw.races;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ###Create tables for JSON files
-- MAGIC 1. Create constructor table
-- MAGIC -> Single Line Json

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC # Step 1 - Set storage access (skip if already set in previous cell)
-- MAGIC spark.conf.set(
-- MAGIC     "fs.azure.account.key.formula1dl06.dfs.core.windows.net",
-- MAGIC     "<STORAGE_KEY_PLACEHOLDER>"
-- MAGIC )
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.constructors")
-- MAGIC # Step 2 - Read single line JSON files
-- MAGIC constructors_df = spark.read \
-- MAGIC     .option("inferSchema", "true") \
-- MAGIC     .json("abfss://raw@formula1dl06.dfs.core.windows.net/constructors.json")
-- MAGIC
-- MAGIC
-- MAGIC # Step 3 - Verify
-- MAGIC print("=== Constructors ===")
-- MAGIC constructors_df.show()
-- MAGIC constructors_df.printSchema()
-- MAGIC
-- MAGIC
-- MAGIC # Step 4 - Save as Delta managed tables
-- MAGIC constructors_df.write.mode("overwrite").format("delta").saveAsTable("f1_raw.constructors")

-- COMMAND ----------

select * from f1_raw.constructors;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ###Create drivers table 
-- MAGIC -> Single Line Json

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC # Step 1 - Set storage access (skip if already set in previous cell)
-- MAGIC spark.conf.set(
-- MAGIC     "fs.azure.account.key.formula1dl06.dfs.core.windows.net",
-- MAGIC     "<STORAGE_KEY_PLACEHOLDER>"
-- MAGIC )
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.drivers")
-- MAGIC # Step 2 - Read single line JSON files
-- MAGIC drivers_df = spark.read \
-- MAGIC     .option("inferSchema", "true") \
-- MAGIC     .json("abfss://raw@formula1dl06.dfs.core.windows.net/drivers.json")
-- MAGIC
-- MAGIC # Step 3 - Verify
-- MAGIC print("=== Drivers ===")
-- MAGIC drivers_df.show()
-- MAGIC drivers_df.printSchema()
-- MAGIC
-- MAGIC # Step 4 - Save as Delta managed tables
-- MAGIC drivers_df.write.mode("overwrite").format("delta").saveAsTable("f1_raw.drivers")

-- COMMAND ----------

select * from f1_raw.drivers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ###Create Results table

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC # Step 1 - Set storage access (skip if already set)
-- MAGIC spark.conf.set(
-- MAGIC     "fs.azure.account.key.formula1dl06.dfs.core.windows.net",
-- MAGIC     "<STORAGE_KEY_PLACEHOLDER>"
-- MAGIC )
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.results")
-- MAGIC # Step 2 - Read results single line JSON
-- MAGIC results_df = spark.read \
-- MAGIC     .option("inferSchema", "true") \
-- MAGIC     .json("abfss://raw@formula1dl06.dfs.core.windows.net/results.json")
-- MAGIC
-- MAGIC # Step 3 - Verify
-- MAGIC print("=== Results ===")
-- MAGIC results_df.show()
-- MAGIC results_df.printSchema()
-- MAGIC
-- MAGIC # Step 4 - Save as Delta managed table
-- MAGIC results_df.write.mode("overwrite").format("delta").saveAsTable("f1_raw.results")

-- COMMAND ----------

select * from f1_raw.results;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ###Create Pit stops table
-- MAGIC -> Multi Line Json

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC # Step 1 - Set storage access (skip if already set)
-- MAGIC spark.conf.set(
-- MAGIC     "fs.azure.account.key.formula1dl06.dfs.core.windows.net",
-- MAGIC     "<STORAGE_KEY_PLACEHOLDER>"
-- MAGIC )
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.pit_stops")
-- MAGIC # Step 2 - Read pit_stops multi line JSON
-- MAGIC pit_stops_df = spark.read \
-- MAGIC     .option("inferSchema", "true") \
-- MAGIC     .option("multiLine", "true") \
-- MAGIC     .json("abfss://raw@formula1dl06.dfs.core.windows.net/pit_stops.json")
-- MAGIC
-- MAGIC # Step 3 - Verify
-- MAGIC print("=== Pit Stops ===")
-- MAGIC pit_stops_df.show()
-- MAGIC pit_stops_df.printSchema()
-- MAGIC
-- MAGIC # Step 4 - Save as Delta managed table
-- MAGIC pit_stops_df.write.mode("overwrite").format("delta").saveAsTable("f1_raw.pit_stops")

-- COMMAND ----------

select * from f1_raw.pit_stops;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ###Create Lap Times Table
-- MAGIC -> Multi CSV Files

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC from pyspark.sql.types import StructType, StructField, IntegerType, StringType
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.lap_times")
-- MAGIC # Step 1 - Define schema manually
-- MAGIC lap_times_schema = StructType([
-- MAGIC     StructField("raceId", IntegerType(), True),
-- MAGIC     StructField("driverId", IntegerType(), True),
-- MAGIC     StructField("lap", IntegerType(), True),
-- MAGIC     StructField("position", IntegerType(), True),
-- MAGIC     StructField("time", StringType(), True),
-- MAGIC     StructField("milliseconds", IntegerType(), True)
-- MAGIC ])
-- MAGIC
-- MAGIC # Step 2 - Read with schema
-- MAGIC lap_times_df = spark.read \
-- MAGIC     .schema(lap_times_schema) \
-- MAGIC     .csv("abfss://raw@formula1dl06.dfs.core.windows.net/lap_times/")
-- MAGIC
-- MAGIC # Step 3 - Verify
-- MAGIC print("=== Lap Times ===")
-- MAGIC lap_times_df.show()
-- MAGIC lap_times_df.printSchema()
-- MAGIC print("Total Records:", lap_times_df.count())
-- MAGIC
-- MAGIC # Step 4 - Save as Delta managed table
-- MAGIC lap_times_df.write.mode("overwrite").format("delta").option("mergeSchema", "true").saveAsTable("f1_raw.lap_times")

-- COMMAND ----------

select * from f1_raw.lap_times;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ###Create Qualifying Table
-- MAGIC -> Json file
-- MAGIC -> Multi JSON
-- MAGIC -> Multi Files

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC # Step 0 - Drop existing table
-- MAGIC spark.sql("DROP TABLE IF EXISTS f1_raw.qualifying")
-- MAGIC
-- MAGIC # Step 1 - Read all qualifying multi line JSON files from folder
-- MAGIC qualifying_df = spark.read \
-- MAGIC     .option("inferSchema", "true") \
-- MAGIC     .option("multiLine", "true") \
-- MAGIC     .json("abfss://raw@formula1dl06.dfs.core.windows.net/qualifying/")
-- MAGIC
-- MAGIC # Step 2 - Verify
-- MAGIC print("=== Qualifying ===")
-- MAGIC qualifying_df.show()
-- MAGIC qualifying_df.printSchema()
-- MAGIC print("Total Records:", qualifying_df.count())
-- MAGIC
-- MAGIC # Step 3 - Save as Delta managed table
-- MAGIC qualifying_df.write \
-- MAGIC     .mode("overwrite") \
-- MAGIC     .format("delta") \
-- MAGIC     .saveAsTable("f1_raw.qualifying")

-- COMMAND ----------

select * from f1_raw.qualifying;

-- COMMAND ----------

