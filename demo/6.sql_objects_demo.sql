-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## Lesson Objectives
-- MAGIC 1. Spark SQL documentation (https://spark.apache.org/docs/latest/sql-ref-syntax.html#ddl-statements)
-- MAGIC 2. Create Database demo
-- MAGIC 3. Data tab in the UI
-- MAGIC 4. SHOW command
-- MAGIC 5. Describe command
-- MAGIC 6. Find the current databse

-- COMMAND ----------

CREATE DATABASE IF NOT EXISTS demo;

-- COMMAND ----------

SHOW databases;

-- COMMAND ----------

DESC DATABASE demo;

-- COMMAND ----------

DESCRIBE DATABASE EXTENDED demo;

-- COMMAND ----------

SELECT CURRENT_DATABASE();

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

SHOW TABLES IN demo;

-- COMMAND ----------

USE demo;

-- COMMAND ----------

SELECT CURRENT_DATABASE();
SHOW TABLES;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Objectives
-- MAGIC 1. Create managed table using Python
-- MAGIC 2. Create managed table usimg SQL
-- MAGIC 3. Effect of dropping a managed table
-- MAGIC 4. Describe table

-- COMMAND ----------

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
-- MAGIC display(dbutils.fs.ls("abfss://processed@formula1dl06.dfs.core.windows.net/"))

-- COMMAND ----------

-- DBTITLE 1,Cell 16
-- MAGIC %python
-- MAGIC # Define folder paths from configuration
-- MAGIC raw_folder_path = 'abfss://raw@formula1dl06.dfs.core.windows.net'
-- MAGIC processed_folder_path = 'abfss://processed@formula1dl06.dfs.core.windows.net'
-- MAGIC presentation_folder_path = 'abfss://presentation@formula1dl06.dfs.core.windows.net'

-- COMMAND ----------

-- MAGIC %python
-- MAGIC race_results_df = spark.read.parquet(f"{presentation_folder_path}/race_results")
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Alternative: Create view over Parquet files
-- If you need to keep Parquet format, create a view instead
CREATE OR REPLACE VIEW databricks_course_ws.demo.race_results_python AS
SELECT * FROM parquet.`abfss://presentation@formula1dl06.dfs.core.windows.net/race_results`;

-- COMMAND ----------

-- DBTITLE 1,Option 2: Save as Parquet files (no table)
-- MAGIC %python
-- MAGIC # Alternative: Save as Parquet files without creating a table
-- MAGIC # race_results_df.write.format("parquet").mode("overwrite").save(f"{presentation_folder_path}/race_results_python")

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

DESC EXTENDED race_results_python;

-- COMMAND ----------

SELECT * FROM demo.race_results_python;

-- COMMAND ----------

CREATE TABLE race_results_sql
AS
SELECT *
FROM demo.race_results_python
WHERE race_year = 2019;

-- COMMAND ----------

SELECT current_database();

-- COMMAND ----------

DROP TABLE race_results_sql

-- COMMAND ----------

SHOW TABLES IN demo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ###Objectives
-- MAGIC 1. Create external table using Python
-- MAGIC 2. Create external table using SQL
-- MAGIC 3. Effect of dropping an external table

-- COMMAND ----------

-- DBTITLE 1,Untitled
-- MAGIC %python
-- MAGIC race_results_df.write.format("parquet").option("path", "abfss://presentation@formula1dl06.dfs.core.windows.net/race_results_ext_py").saveAsTable("demo.race_results_ext_py")

-- COMMAND ----------

-- DBTITLE 1,Cell 29
-- Create view over Parquet files (no external location needed)
CREATE OR REPLACE VIEW demo.race_results_ext_py AS
SELECT * FROM parquet.`abfss://presentation@formula1dl06.dfs.core.windows.net/race_results`;

-- COMMAND ----------

