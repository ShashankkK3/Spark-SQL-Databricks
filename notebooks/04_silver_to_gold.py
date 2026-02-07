# Databricks notebook source
SILVER_EXPEDIA = "spark_catalog.silver.expedia_processed"
SILVER_HW      = "spark_catalog.silver.hotel_weather_processed"

expedia_s = spark.table(SILVER_EXPEDIA)
hw_s = spark.table(SILVER_HW)

print("Expedia Count",expedia_s.count())
print("Hotel-Weather Count",hw_s.count())


# COMMAND ----------

from pii_crypto import PiiCrypto

PII_HW = ["name", "address"]

hw = PiiCrypto.decrypt_df(hw_s, PII_HW)
expedia = expedia_s


# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ## 🟢 TASK 1
# MAGIC ### Top 10 Hotels with Maximum Absolute Temperature Difference by Month

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

weather_monthly = (
    hw
    .withColumn("month", date_format(col("wthr_date"), "yyyy-MM"))
    .groupBy(col("id").alias("hotel_key"), "month")
    .agg(
        (max("avg_tmpr_c") - min("avg_tmpr_c")).alias("temp_diff_c"),
        abs(max("avg_tmpr_c") - min("avg_tmpr_c")).alias("abs_temp_diff_c")
    )
)

w = Window.partitionBy("month").orderBy(col("abs_temp_diff_c").desc())

top10_temp = (
    weather_monthly
    .withColumn("rn", row_number().over(w))
    .filter(col("rn") <= 10)
    .drop("rn")
)

display(top10_temp.limit(50))


# COMMAND ----------

# MAGIC %md
# MAGIC ##🟢 TASK 2
# MAGIC ###Top 10 Most Visited Hotels per Month

# COMMAND ----------

visits = (
    expedia
    .withColumn("ci", to_date("srch_ci"))
    .withColumn("co", to_date("srch_co"))
    .filter(col("ci").isNotNull() & col("co").isNotNull() & (col("co") > col("ci")))
    .withColumn("m_start", trunc(col("ci"), "month"))
    .withColumn("m_end", trunc(date_sub(col("co"), 1), "month"))
    .withColumn("months", sequence(col("m_start"), col("m_end"), expr("interval 1 month")))
    .withColumn("month_dt", explode(col("months")))
    .withColumn("month", date_format(col("month_dt"), "yyyy-MM"))
)

busiest = (
    visits
    .groupBy("hotel_id", "month")
    .agg(count(lit(1)).alias("visit_count"))
)

w2 = Window.partitionBy("month").orderBy(col("visit_count").desc())

top10_busiest = (
    busiest
    .withColumn("rn", row_number().over(w2))
    .filter(col("rn") <= 10)
    .drop("rn")
)
print("Task 2 Output")
display(top10_busiest)


# COMMAND ----------

# MAGIC %md
# MAGIC ##🟢 TASK 3
# MAGIC ###Weather Trend for Extended Stays (> 7 days)

# COMMAND ----------

expedia2 = expedia.withColumn("hotel_id_str", col("hotel_id").cast("string"))

stays = (
    expedia2
    .withColumn("ci", to_date("srch_ci"))
    .withColumn("co", to_date("srch_co"))
    .withColumn("duration_days", datediff(col("co"), col("ci")))
    .filter(col("duration_days") > 7)
    .filter(col("ci").isNotNull() & col("co").isNotNull())
    .withColumn(
        "stay_id",
        sha2(concat_ws("||", col("hotel_id_str"), col("ci").cast("string"), col("co").cast("string")), 256)
    )
)

hw_daily = (
    hw
    .withColumn("w_date", to_date("wthr_date"))
    .select(col("id").alias("hotel_key"), "w_date", "avg_tmpr_c", "name", "address", "city", "country")
)

joined = (
    stays.alias("e")
    .join(
        hw_daily.alias("w"),
        (col("e.hotel_id_str") == col("w.hotel_key")) &
        (col("w.w_date") >= col("e.ci")) &
        (col("w.w_date") < col("e.co")),
        "inner"
    )
    .select(
        col("e.stay_id"),
        col("e.hotel_id"),
        col("e.ci"),
        col("e.co"),
        col("e.duration_days"),
        col("w.w_date"),
        col("w.avg_tmpr_c"),
        col("w.name"),
        col("w.address"),
        col("w.city"),
        col("w.country")
    )
)

print("Task 3 join rows:", joined.count())
display(joined.limit(50))


# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import *

w_asc  = Window.partitionBy("stay_id").orderBy(col("w_date").asc())
w_desc = Window.partitionBy("stay_id").orderBy(col("w_date").desc())

weather_trend_extended_stay = (
    joined
    .withColumn("first_temp", first("avg_tmpr_c").over(w_asc))
    .withColumn("last_temp",  first("avg_tmpr_c").over(w_desc))
    .groupBy(
        "stay_id","hotel_id","ci","co","duration_days",
        "name","address","city","country","first_temp","last_temp"
    )
    .agg(avg("avg_tmpr_c").alias("avg_temp_during_stay"))
    .withColumn("weather_trend", col("last_temp") - col("first_temp"))
)

display(weather_trend_extended_stay.limit(20))
print("Task 3 Output rows count")
display(weather_trend_extended_stay.count())


# COMMAND ----------

top10_temp.write.format("delta").mode("overwrite") \
    .saveAsTable("spark_catalog.gold.top_10_temp_diff_monthly")

top10_busiest.write.format("delta").mode("overwrite") \
    .saveAsTable("spark_catalog.gold.top_10_busiest_hotels_monthly")

weather_trend_extended_stay.write.format("delta").mode("overwrite") \
    .saveAsTable("spark_catalog.gold.weather_trend_extended_stay")


# COMMAND ----------

