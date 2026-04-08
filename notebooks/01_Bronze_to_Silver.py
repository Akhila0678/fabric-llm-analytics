# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze to Silver Transformation
# MAGIC
# MAGIC This notebook reads raw LLM API logs from the Bronze layer and performs:
# MAGIC - Data validation and cleansing
# MAGIC - Type casting and schema enforcement
# MAGIC - Data quality checks
# MAGIC - Writes to Silver Delta Lake table

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read Bronze Data

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Read raw CSV from Bronze layer
bronze_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("Files/bronze/llm_logs/llm_logs.csv")

print(f"📊 Bronze records loaded: {bronze_df.count():,}")
print("\n" + "="*60)
bronze_df.printSchema()
print("="*60)
bronze_df.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Data Cleansing & Transformation

# COMMAND ----------

# Clean and validate data for Silver layer
silver_df = bronze_df \
    .filter(col("request_id").isNotNull()) \
    .filter(col("timestamp").isNotNull()) \
    .withColumn("timestamp", to_timestamp(col("timestamp"))) \
    .withColumn("date", to_date(col("timestamp"))) \
    .withColumn("year", year(col("timestamp"))) \
    .withColumn("month", month(col("timestamp"))) \
    .withColumn("day", dayofmonth(col("timestamp"))) \
    .withColumn("hour", hour(col("timestamp"))) \
    .withColumn("day_of_week", dayofweek(col("timestamp"))) \
    .withColumn("success", col("success").cast("boolean")) \
    .withColumn("input_tokens", col("input_tokens").cast("integer")) \
    .withColumn("output_tokens", col("output_tokens").cast("integer")) \
    .withColumn("total_tokens", col("total_tokens").cast("integer")) \
    .withColumn("latency_ms", col("latency_ms").cast("double")) \
    .withColumn("cost_usd", col("cost_usd").cast("double")) \
    .withColumn("processing_timestamp", current_timestamp()) \
    .withColumn("data_quality_score",
                when(
                    (col("total_tokens") > 0) &
                    (col("latency_ms") > 0) &
                    (col("cost_usd") >= 0),
                    1.0
                ).otherwise(0.5)
    )

print(f"✅ Silver records after cleaning: {silver_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Data Quality Checks

# COMMAND ----------

# Null value check
print("\n📋 Null Value Analysis:")
print("="*60)
null_counts = silver_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in silver_df.columns
])
null_counts.show()

# Data distribution
print("\n📊 Data Distribution:")
print("="*60)
silver_df.groupBy("model", "use_case").count() \
    .orderBy(desc("count")) \
    .show(10)

# Success rate by model
print("\n✅ Success Rate by Model:")
print("="*60)
silver_df.groupBy("model") \
    .agg(
        count("*").alias("total_requests"),
        (sum(when(col("success") == True, 1).otherwise(0)) / count("*") * 100).alias("success_rate_pct")
    ) \
    .orderBy(desc("total_requests")) \
    .show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write to Silver Delta Table

# COMMAND ----------

# Save as managed Delta table in Lakehouse
silver_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("date") \
    .saveAsTable("llm_interactions_silver")

print("✅ Silver table created successfully with partitioning by date")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verify Table Creation

# COMMAND ----------

# Verify the table
result = spark.sql("SELECT COUNT(*) as record_count FROM llm_interactions_silver")
record_count = result.collect()[0]['record_count']

print(f"\n{'='*60}")
print(f"🎉 SUCCESS! Silver table contains {record_count:,} records")
print(f"{'='*60}\n")

# Show sample data
print("Sample records from Silver table:")
spark.sql("""
    SELECT
        request_id,
        timestamp,
        model,
        use_case,
        department,
        total_tokens,
        latency_ms,
        cost_usd,
        success
    FROM llm_interactions_silver
    ORDER BY timestamp DESC
    LIMIT 10
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Table Metadata

# COMMAND ----------

# Show table properties
print("📋 Table Metadata:")
print("="*60)
spark.sql("DESCRIBE EXTENDED llm_interactions_silver").show(truncate=False)
