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

circuits_df = spark.read.parquet(f"{processed_folder_path}/circuits") \
    .filter("circuit_id <= 70") \
    .withColumnRenamed("name", "circuit_name") 

# COMMAND ----------

races_df = spark.read.parquet(f"{processed_folder_path}/races").filter("race_year = 2019") \
    .withColumnRenamed("name", "race_name") 

# COMMAND ----------

# join two dataframe
races_circuits_df = circuits_df.join(races_df, circuits_df.circuit_id == races_df.circuit_id, "inner") \
    .select(circuits_df.circuit_name,circuits_df.location,circuits_df.country, races_df.race_name,races_df.round)
display(races_circuits_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ####Outer Join###

# COMMAND ----------

#left Outer Join
races_circuits_df = circuits_df.join(races_df, circuits_df.circuit_id == races_df.circuit_id, "left") \
    .select(circuits_df.circuit_name,circuits_df.location,circuits_df.country, races_df.race_name,races_df.round)
display(races_circuits_df)

# COMMAND ----------

# right outer join
races_circuits_df = circuits_df.join(races_df, circuits_df.circuit_id == races_df.circuit_id, "right") \
    .select(circuits_df.circuit_name,circuits_df.location,circuits_df.country, races_df.race_name,races_df.round)
display(races_circuits_df)

# COMMAND ----------

#full outer join
races_circuits_df = circuits_df.join(races_df, circuits_df.circuit_id == races_df.circuit_id, "full") \
    .select(circuits_df.circuit_name,circuits_df.location,circuits_df.country, races_df.race_name,races_df.round)
display(races_circuits_df)

# COMMAND ----------

# MAGIC %md 
# MAGIC ####**Semi Joins**

# COMMAND ----------

#similar to Inner Joins
#given only columns of left df
# join two dataframe
races_circuits_df = circuits_df.join(races_df, circuits_df.circuit_id == races_df.circuit_id, "semi") 
display(races_circuits_df)

# COMMAND ----------

# MAGIC %md 
# MAGIC #####**Anti** **Joins**

# COMMAND ----------

races_circuits_df = circuits_df.join(races_df, circuits_df.circuit_id == races_df.circuit_id, "anti") 
display(races_circuits_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #####**Cross Joins**

# COMMAND ----------

race_circuits_df = races_df.crossJoin(circuits_df)
display(race_circuits_df)

# COMMAND ----------

