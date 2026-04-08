# Databricks notebook source
# MAGIC %md
# MAGIC # Silver to Gold Aggregations
# MAGIC
# MAGIC This notebook creates analytics-ready Gold layer tables:
# MAGIC - Daily metrics by model, use case, and department
# MAGIC - Model performance comparison
# MAGIC - Department usage analytics
# MAGIC - Hourly trends

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Load Silver Data

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

# Load Silver table
silver_df = spark.table("llm_interactions_silver")

print(f"📊 Silver records loaded: {silver_df.count():,}")
print(f"Date range: {silver_df.agg(min('date')).collect()[0][0]} to {silver_df.agg(max('date')).collect()[0][0]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Daily Metrics (Fact Table)

# COMMAND ----------

# Create daily aggregations - analytics-ready fact table
daily_metrics = silver_df \
    .groupBy("date", "model", "use_case", "department") \
    .agg(
        count("*").alias("total_requests"),
        sum(when(col("success") == True, 1).otherwise(0)).alias("successful_requests"),
        sum(when(col("success") == False, 1).otherwise(0)).alias("failed_requests"),
        (sum(when(col("success") == True, 1).otherwise(0)) / count("*") * 100).alias("success_rate_pct"),
        sum("input_tokens").alias("total_input_tokens"),
        sum("output_tokens").alias("total_output_tokens"),
        sum("total_tokens").alias("total_tokens"),
        avg("latency_ms").alias("avg_latency_ms"),
        min("latency_ms").alias("min_latency_ms"),
        max("latency_ms").alias("max_latency_ms"),
        percentile_approx("latency_ms", 0.50).alias("p50_latency_ms"),
        percentile_approx("latency_ms", 0.95).alias("p95_latency_ms"),
        percentile_approx("latency_ms", 0.99).alias("p99_latency_ms"),
        sum("cost_usd").alias("total_cost_usd"),
        avg("cost_usd").alias("avg_cost_per_request"),
        (sum("cost_usd") / sum("total_tokens") * 1000).alias("cost_per_1k_tokens"),
        countDistinct("user_id").alias("unique_users")
    ) \
    .orderBy("date", "model")

# Write to Gold table
daily_metrics.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("date") \
    .saveAsTable("llm_daily_metrics_gold")

print("✅ Daily metrics gold table created")
print(f"   Records: {daily_metrics.count():,}")
daily_metrics.show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Model Performance Comparison

# COMMAND ----------

# Overall model performance metrics
model_performance = silver_df \
    .groupBy("model") \
    .agg(
        count("*").alias("total_requests"),
        sum(when(col("success") == True, 1).otherwise(0)).alias("successful_requests"),
        (sum(when(col("success") == True, 1).otherwise(0)) / count("*") * 100).alias("success_rate_pct"),
        avg("latency_ms").alias("avg_latency_ms"),
        percentile_approx("latency_ms", 0.95).alias("p95_latency_ms"),
        sum("input_tokens").alias("total_input_tokens"),
        sum("output_tokens").alias("total_output_tokens"),
        sum("total_tokens").alias("total_tokens"),
        sum("cost_usd").alias("total_cost_usd"),
        avg("cost_usd").alias("avg_cost_per_request"),
        (sum("cost_usd") / sum("total_tokens") * 1000).alias("cost_per_1k_tokens"),
        countDistinct("user_id").alias("unique_users")
    ) \
    .withColumn("avg_tokens_per_request", col("total_tokens") / col("total_requests")) \
    .orderBy(desc("total_requests"))

model_performance.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("llm_model_performance_gold")

print("✅ Model performance gold table created")
model_performance.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Department Usage Analytics

# COMMAND ----------

# Department-level analytics
dept_usage = silver_df \
    .groupBy("department", "use_case") \
    .agg(
        count("*").alias("total_requests"),
        countDistinct("user_id").alias("unique_users"),
        sum("cost_usd").alias("total_cost_usd"),
        avg("latency_ms").alias("avg_latency_ms"),
        sum("total_tokens").alias("total_tokens"),
        (sum(when(col("success") == True, 1).otherwise(0)) / count("*") * 100).alias("success_rate_pct")
    ) \
    .withColumn("avg_cost_per_user", col("total_cost_usd") / col("unique_users")) \
    .orderBy("department", desc("total_requests"))

dept_usage.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("llm_dept_usage_gold")

print("✅ Department usage gold table created")
dept_usage.show(20, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Hourly Trends

# COMMAND ----------

# Hourly usage patterns
hourly_trends = silver_df \
    .groupBy("date", "hour") \
    .agg(
        count("*").alias("total_requests"),
        avg("latency_ms").alias("avg_latency_ms"),
        sum("cost_usd").alias("total_cost_usd"),
        sum("total_tokens").alias("total_tokens"),
        (sum(when(col("success") == True, 1).otherwise(0)) / count("*") * 100).alias("success_rate_pct")
    ) \
    .orderBy("date", "hour")

hourly_trends.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("llm_hourly_trends_gold")

print("✅ Hourly trends gold table created")

# Show peak hours
print("\n📊 Peak Usage Hours:")
hourly_trends.groupBy("hour") \
    .agg(avg("total_requests").alias("avg_requests")) \
    .orderBy(desc("avg_requests")) \
    .show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Use Case Performance

# COMMAND ----------

# Use case performance metrics
use_case_metrics = silver_df \
    .groupBy("use_case") \
    .agg(
        count("*").alias("total_requests"),
        avg("latency_ms").alias("avg_latency_ms"),
        avg("total_tokens").alias("avg_tokens"),
        sum("cost_usd").alias("total_cost_usd"),
        (sum(when(col("success") == True, 1).otherwise(0)) / count("*") * 100).alias("success_rate_pct")
    ) \
    .orderBy(desc("total_requests"))

use_case_metrics.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("llm_use_case_metrics_gold")

print("✅ Use case metrics gold table created")
use_case_metrics.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Cost Analysis

# COMMAND ----------

# Total cost breakdown
cost_summary = spark.sql("""
    SELECT
        'Total Cost' as metric,
        CONCAT('$', ROUND(SUM(cost_usd), 2)) as value
    FROM llm_interactions_silver
    UNION ALL
    SELECT
        'Avg Cost per Request',
        CONCAT('$', ROUND(AVG(cost_usd), 4))
    FROM llm_interactions_silver
    UNION ALL
    SELECT
        'Total Tokens Processed',
        FORMAT_NUMBER(SUM(total_tokens), 0)
    FROM llm_interactions_silver
    UNION ALL
    SELECT
        'Avg Cost per 1K Tokens',
        CONCAT('$', ROUND(SUM(cost_usd) / SUM(total_tokens) * 1000, 4))
    FROM llm_interactions_silver
""")

print("\n💰 Cost Summary:")
print("="*60)
cost_summary.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Summary Statistics

# COMMAND ----------

print("\n" + "="*80)
print("🎉 GOLD LAYER CREATION COMPLETE")
print("="*80)

# List all gold tables
gold_tables = spark.sql("""
    SHOW TABLES
""").filter(col("tableName").like("%gold%"))

print("\n📊 Gold Tables Created:")
gold_tables.show(truncate=False)

# Show record counts
print("\n📈 Record Counts:")
for table_row in gold_tables.collect():
    table_name = table_row['tableName']
    count = spark.table(table_name).count()
    print(f"   {table_name}: {count:,} records")

print("\n" + "="*80)
