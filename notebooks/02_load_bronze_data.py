# Databricks notebook source

import os

BASE = os.getenv("base")
print(BASE)


# COMMAND ----------


EXPEDIA_PATH = f"{BASE}/expedia/"
HOTEL_WEATHER_PATH = f"{BASE}/hotel-weather/"

# COMMAND ----------


expedia_df = (spark.read
  .format("avro")
  .option("pathGlobFilter", "*.avro")          # <-- ignores .avro.crc
  .option("recursiveFileLookup", "true")       # safe even if nested
  .load(EXPEDIA_PATH)
)
display(expedia_df.limit(5))
print(expedia_df.count())


# COMMAND ----------


hotel_weather_df = (spark.read
  .option("recursiveFileLookup", "true")
  .parquet(HOTEL_WEATHER_PATH)
)

display(hotel_weather_df.limit(5))
print(hotel_weather_df.count())


# COMMAND ----------

from pii_crypto import PiiCrypto


# COMMAND ----------


PII_HW = ["name", "address"]
hw_enc = PiiCrypto.encrypt_df(hotel_weather_df, PII_HW)


# COMMAND ----------


print(" Original Table Columns")
display(hotel_weather_df.select("name", "address").limit(5))
print(" Encrypted Table Columns")
display(hw_enc.select("name", "address").limit(5))



# COMMAND ----------


dec = PiiCrypto.decrypt_df(hw_enc, ["name", "address"])
print(" Original Table Columns")

display(hotel_weather_df.select("name", "address").limit(5))
print(" Decrypted Table Columns")
display(dec.select("name", "address").limit(5))


# COMMAND ----------



# COMMAND ----------

spark.sql("SELECT current_catalog() AS catalog, current_schema() AS schema").show(truncate=False)
spark.sql("SHOW CATALOGS").show(truncate=False)


# COMMAND ----------

expedia_df.write.format("delta").mode("overwrite").saveAsTable("spark_catalog.bronze.expedia_raw")
hw_enc.write.format("delta").mode("overwrite").saveAsTable("spark_catalog.bronze.hotel_weather_raw")


# COMMAND ----------

