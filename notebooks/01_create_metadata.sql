-- Databricks notebook source
-- MAGIC %python
-- MAGIC STORAGE_ACCOUNT = "stdevwesteuropeb12v"
-- MAGIC CONTAINER = "data"
-- MAGIC ACCOUNT_KEY = "MHdkXzxjAFNWXI8F3SciiaZQAuAy9kTUayPIRXH1JsntNl1n0quuS2CN+/jQQQFNOT/vkVCXy6jW+AStPwZzPg=="
-- MAGIC
-- MAGIC spark.conf.set(
-- MAGIC   f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
-- MAGIC   ACCOUNT_KEY
-- MAGIC )
-- MAGIC
-- MAGIC BASE = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
-- MAGIC print(BASE)
-- MAGIC
-- MAGIC
-- MAGIC

-- COMMAND ----------


CREATE SCHEMA IF NOT EXISTS bronze MANAGED LOCATION 'abfss://data@stdevwesteuropeb12v.dfs.core.windows.net/warehouse/bronze'


-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS silver MANAGED LOCATION 'abfss://data@stdevwesteuropeb12v.dfs.core.windows.net/warehouse/silver'


-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS gold
MANAGED LOCATION 'abfss://data@stdevwesteuropeb12v.dfs.core.windows.net/warehouse/gold'


-- COMMAND ----------

SHOW CATALOGS;


-- COMMAND ----------

CREATE DATABASE IF NOT EXISTS spark_catalog.bronze
LOCATION 'abfss://data@stdevwesteuropeb12v.dfs.core.windows.net/warehouse/bronze';


-- COMMAND ----------

CREATE DATABASE IF NOT EXISTS spark_catalog.silver
LOCATION 'abfss://data@stdevwesteuropeb12v.dfs.core.windows.net/warehouse/silver';


-- COMMAND ----------

CREATE DATABASE IF NOT EXISTS spark_catalog.gold
LOCATION 'abfss://data@stdevwesteuropeb12v.dfs.core.windows.net/warehouse/gold';


-- COMMAND ----------

SHOW DATABASES;


-- COMMAND ----------

