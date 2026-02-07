# Databricks notebook source
BRONZE_EXPEDIA = "spark_catalog.bronze.expedia_raw"
BRONZE_HW      = "spark_catalog.bronze.hotel_weather_raw"

expedia_bronze = spark.table(BRONZE_EXPEDIA)
hw_bronze      = spark.table(BRONZE_HW)

print("Expedia rows:", expedia_bronze.count())
print("HW rows:", hw_bronze.count())


# COMMAND ----------

from pii_crypto import PiiCrypto

PII_EXPEDIA = []  # no pii in your expedia schema
PII_HW = ["name", "address"]

expedia_plain = expedia_bronze  # nothing to decrypt
hw_plain = PiiCrypto.decrypt_df(hw_bronze, PII_HW)


# COMMAND ----------

display(hw_plain.select("name","address").limit(5))


# COMMAND ----------

# A] Trim all String Columns
from pyspark.sql.functions import col, trim

def trim_all_strings(df):
    out = df
    for c, t in df.dtypes:
        if t == "string":
            out = out.withColumn(c, trim(col(c)))
    return out


# COMMAND ----------

# B) Replace blanks with null for all string columns

from pyspark.sql.functions import when

def blanks_to_null(df):
    out = df
    for c, t in df.dtypes:
        if t == "string":
            out = out.withColumn(c, when(col(c) == "", None).otherwise(col(c)))
    return out


# COMMAND ----------

# 4) Transform Expedia (dates + cleanup + drop nulls + dedupe)

from pyspark.sql.functions import to_timestamp

expedia_silver_plain = expedia_plain
expedia_silver_plain = trim_all_strings(expedia_silver_plain)
expedia_silver_plain = blanks_to_null(expedia_silver_plain)

# standardize timestamps (adjust patterns if needed)
expedia_silver_plain = (expedia_silver_plain
    .withColumn("date_time", to_timestamp(col("date_time")))
    .withColumn("srch_ci", to_timestamp(col("srch_ci")))
    .withColumn("srch_co", to_timestamp(col("srch_co")))
)

# cast types if needed (hotel_id already long, but safe)
expedia_silver_plain = (expedia_silver_plain
    .withColumn("hotel_id", col("hotel_id").cast("long"))
)

# remove nulls in critical fields (choose the important ones)
expedia_silver_plain = expedia_silver_plain.dropna(subset=["id", "hotel_id", "srch_ci", "srch_co"])

# remove duplicates
expedia_silver_plain = expedia_silver_plain.dropDuplicates()


# COMMAND ----------

display(expedia_silver_plain.limit(5))


# COMMAND ----------

expedia_silver = expedia_silver_plain


# COMMAND ----------

from pyspark.sql.functions import to_timestamp

hw_silver_plain = hw_plain
hw_silver_plain = trim_all_strings(hw_silver_plain)
hw_silver_plain = blanks_to_null(hw_silver_plain)

# standardize date
hw_silver_plain = hw_silver_plain.withColumn("wthr_date", to_timestamp(col("wthr_date")))

# cast numeric types (safe)
hw_silver_plain = (hw_silver_plain
    .withColumn("avg_tmpr_c", col("avg_tmpr_c").cast("double"))
    .withColumn("avg_tmpr_f", col("avg_tmpr_f").cast("double"))
    .withColumn("latitude", col("latitude").cast("double"))
    .withColumn("longitude", col("longitude").cast("double"))
)

# rename geohash column consistently (you have geoHash with capital H)
# this helps joins later
if "geoHash" in hw_silver_plain.columns and "geohash" not in hw_silver_plain.columns:
    hw_silver_plain = hw_silver_plain.withColumnRenamed("geoHash", "geohash")

# remove nulls in critical fields
hw_silver_plain = hw_silver_plain.dropna(subset=["id", "geohash", "wthr_date", "avg_tmpr_c"])

# remove duplicates
hw_silver_plain = hw_silver_plain.dropDuplicates()


# COMMAND ----------

display(hw_silver_plain.limit(5))


# COMMAND ----------

hw_silver = PiiCrypto.encrypt_df(hw_silver_plain, ["name", "address"])


# COMMAND ----------

display(hw_silver.select("name","address").limit(5))


# COMMAND ----------

SILVER_EXPEDIA = "spark_catalog.silver.expedia_processed"
SILVER_HW      = "spark_catalog.silver.hotel_weather_processed"

(expedia_silver.write
 .format("delta")
 .mode("overwrite")
 .saveAsTable(SILVER_EXPEDIA)
)

(hw_silver.write
 .format("delta")
 .mode("overwrite")
 .saveAsTable(SILVER_HW)
)


# COMMAND ----------

spark.sql("SHOW TABLES IN silver").show(truncate=False)
display(spark.table(SILVER_HW).select("name","address").limit(5))


# COMMAND ----------

def count_rows(df, name):
    c = df.count()
    print(f"{name} row count = {c}")
    return c

# Bronze (raw)
bronze_expedia_cnt = count_rows(expedia_bronze, "BRONZE expedia_raw")
bronze_hw_cnt      = count_rows(hw_bronze, "BRONZE hotel_weather_raw")

# After transformations (plain/silver df)
silver_expedia_cnt = count_rows(expedia_silver_plain, "TRANSFORMED expedia (before write)")
silver_hw_cnt      = count_rows(hw_silver_plain, "TRANSFORMED hotel_weather (before re-encrypt)")

print("\nDropped rows:")
print("Expedia dropped =", bronze_expedia_cnt - silver_expedia_cnt)
print("HW dropped      =", bronze_hw_cnt - silver_hw_cnt)


# COMMAND ----------

count_rows(hw_silver, "SILVER HW after re-encrypt")


# COMMAND ----------

print("=== BRONZE expedia schema ===")
expedia_bronze.printSchema()

print("\n=== SILVER expedia schema (transformed) ===")
expedia_silver_plain.printSchema()

print("\n=== BRONZE hotel_weather schema ===")
hw_bronze.printSchema()

print("\n=== SILVER hotel_weather schema (transformed) ===")
hw_silver_plain.printSchema()


# COMMAND ----------

def schema_map(df):
    # returns dict col -> datatype string
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}

def compare_schema(df_before, df_after, name_before="BEFORE", name_after="AFTER"):
    b = schema_map(df_before)
    a = schema_map(df_after)

    added = sorted(set(a) - set(b))
    removed = sorted(set(b) - set(a))
    common = sorted(set(a) & set(b))
    changed_type = sorted([(c, b[c], a[c]) for c in common if b[c] != a[c]])

    print(f"\n=== Schema diff: {name_before} -> {name_after} ===")
    print("Added columns:", added if added else "None")
    print("Removed columns:", removed if removed else "None")
    print("Changed types:")
    if changed_type:
        for c, t1, t2 in changed_type:
            print(f" - {c}: {t1}  ->  {t2}")
    else:
        print(" None")

# Expedia
compare_schema(expedia_bronze, expedia_silver_plain, "BRONZE expedia_raw", "TRANSFORMED expedia")

# Hotel weather
compare_schema(hw_bronze, hw_silver_plain, "BRONZE hotel_weather_raw", "TRANSFORMED hotel_weather")


# COMMAND ----------



# COMMAND ----------

