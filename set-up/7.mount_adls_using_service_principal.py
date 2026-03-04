# Databricks notebook source
# DBTITLE 1,Cell 1
# MAGIC %md
# MAGIC # Access Azure Data Lake using Service Principal (Direct Access)
# MAGIC 1. Get client_id, tenant_id and client_secret from key vault.
# MAGIC 2. Set Spark config with App/Client Id, Directory/Tenant Id & Secret.
# MAGIC 3. Access ADLS directly using abfss:// protocol (DBFS mounts are deprecated in Unity Catalog workspaces)
# MAGIC 4. Read and write data using the direct ADLS paths

# COMMAND ----------

#client_id = "<CLIENT_ID>"
#tenant_id = "<TENANT_ID>"
#client_secret = "<CLIENT_SECRET>"

client_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-id")
tenant_id = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-tenant-id")
client_secret = dbutils.secrets.get(scope="formula1-scope", key="formula1-app-client-secret")

# COMMAND ----------

configs = {"fs.azure.account.auth.type": "OAuth",
          "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
          "fs.azure.account.oauth2.client.id": client_id,
          "fs.azure.account.oauth2.client.secret": client_secret,
          "fs.azure.account.oauth2.client.endpoint": f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"}

# COMMAND ----------

# DBTITLE 1,Cell 4
# Set Spark configurations for direct access to ADLS
for key, value in configs.items():
    spark.conf.set(key, value)

print("Spark configurations set successfully for direct ADLS access")

# COMMAND ----------

# DBTITLE 1,Cell 5
# Access ADLS directly without mounting
display(dbutils.fs.ls("abfss://demo@formula1dl06.dfs.core.windows.net/circuits (1).csv"))

# COMMAND ----------

display(spark.read.csv("abfss://demo@formula1dl06.dfs.core.windows.net/circuits (1).csv"))

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Option 3: Set a notebook-level variable as your 'mount point'
# Define your "mount point" as a variable
MOUNT_POINT = "abfss://demo@formula1dl06.dfs.core.windows.net"

# Now use it throughout your notebook like a mount
df = spark.read.csv(f"{MOUNT_POINT}/circuits (1).csv")
display(df)

# List files like you would with dbutils.fs.ls("/mnt/...")
display(dbutils.fs.ls(MOUNT_POINT))

# COMMAND ----------

display(dbutils.fs.mounts())

# COMMAND ----------
