# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality Framework
# MAGIC
# MAGIC Comprehensive data quality checks including:
# MAGIC - Null value validation
# MAGIC - Range checks
# MAGIC - Referential integrity
# MAGIC - Duplicate detection
# MAGIC - Business rule validation

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

# Load Silver table
silver_df = spark.table("llm_interactions_silver")
print(f"📊 Analyzing {silver_df.count():,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Data Quality Check Functions

# COMMAND ----------

def check_null_values(df, table_name, critical_columns):
    """Check for null values in critical columns"""
    results = []

    for col_name in critical_columns:
        null_count = df.filter(col(col_name).isNull()).count()
        total_count = df.count()
        null_pct = (null_count / total_count * 100) if total_count > 0 else 0

        results.append({
            'check_timestamp': datetime.now(),
            'table_name': table_name,
            'check_category': 'null_check',
            'check_name': f'null_check_{col_name}',
            'status': 'PASS' if null_count == 0 else 'FAIL',
            'records_checked': total_count,
            'records_failed': null_count,
            'failure_rate_pct': round(null_pct, 2),
            'details': f'{null_count} null values found ({null_pct:.2f}%)'
        })

    return results


def check_value_ranges(df, table_name):
    """Check if values are within expected ranges"""
    results = []
    total_count = df.count()

    # Token range check (0 to 100,000)
    invalid_tokens = df.filter(
        (col('total_tokens') < 0) | (col('total_tokens') > 100000)
    ).count()

    results.append({
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'range_check',
        'check_name': 'token_range_check',
        'status': 'PASS' if invalid_tokens == 0 else 'FAIL',
        'records_checked': total_count,
        'records_failed': invalid_tokens,
        'failure_rate_pct': round(invalid_tokens / total_count * 100, 2),
        'details': f'{invalid_tokens} records with tokens outside 0-100,000 range'
    })

    # Latency check (should be positive)
    invalid_latency = df.filter(
        (col('latency_ms') <= 0) | (col('latency_ms') > 60000)
    ).count()

    results.append({
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'range_check',
        'check_name': 'latency_range_check',
        'status': 'PASS' if invalid_latency == 0 else 'WARNING',
        'records_checked': total_count,
        'records_failed': invalid_latency,
        'failure_rate_pct': round(invalid_latency / total_count * 100, 2),
        'details': f'{invalid_latency} records with latency outside 0-60000ms range'
    })

    # Cost check (should be non-negative)
    invalid_cost = df.filter(col('cost_usd') < 0).count()

    results.append({
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'range_check',
        'check_name': 'cost_range_check',
        'status': 'PASS' if invalid_cost == 0 else 'FAIL',
        'records_checked': total_count,
        'records_failed': invalid_cost,
        'failure_rate_pct': round(invalid_cost / total_count * 100, 2),
        'details': f'{invalid_cost} records with negative cost'
    })

    return results


def check_referential_integrity(df, table_name):
    """Check referential integrity for categorical columns"""
    results = []
    total_count = df.count()

    # Valid models
    valid_models = ['gpt-4', 'gpt-3.5-turbo', 'claude-sonnet-3.5', 'claude-opus']
    invalid_models = df.filter(~col('model').isin(valid_models)).count()

    results.append({
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'referential_integrity',
        'check_name': 'model_validity_check',
        'status': 'PASS' if invalid_models == 0 else 'FAIL',
        'records_checked': total_count,
        'records_failed': invalid_models,
        'failure_rate_pct': round(invalid_models / total_count * 100, 2),
        'details': f'{invalid_models} records with invalid model names'
    })

    # Valid use cases
    valid_use_cases = ['code_generation', 'document_qa', 'summarization', 'translation', 'chat']
    invalid_use_cases = df.filter(~col('use_case').isin(valid_use_cases)).count()

    results.append({
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'referential_integrity',
        'check_name': 'use_case_validity_check',
        'status': 'PASS' if invalid_use_cases == 0 else 'FAIL',
        'records_checked': total_count,
        'records_failed': invalid_use_cases,
        'failure_rate_pct': round(invalid_use_cases / total_count * 100, 2),
        'details': f'{invalid_use_cases} records with invalid use cases'
    })

    return results


def check_duplicates(df, table_name, key_column):
    """Check for duplicate records"""
    total_count = df.count()
    duplicate_count = df.groupBy(key_column).count().filter(col('count') > 1).count()

    return [{
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'duplicate_check',
        'check_name': f'duplicate_check_{key_column}',
        'status': 'PASS' if duplicate_count == 0 else 'FAIL',
        'records_checked': total_count,
        'records_failed': duplicate_count,
        'failure_rate_pct': round(duplicate_count / total_count * 100, 2),
        'details': f'{duplicate_count} duplicate {key_column} values found'
    }]


def check_business_rules(df, table_name):
    """Check business logic rules"""
    results = []
    total_count = df.count()

    # Rule 1: Failed requests should have output_tokens = 0
    invalid_failed_requests = df.filter(
        (col('success') == False) & (col('output_tokens') > 0)
    ).count()

    results.append({
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'business_rule',
        'check_name': 'failed_request_tokens_check',
        'status': 'PASS' if invalid_failed_requests == 0 else 'WARNING',
        'records_checked': total_count,
        'records_failed': invalid_failed_requests,
        'failure_rate_pct': round(invalid_failed_requests / total_count * 100, 2),
        'details': f'{invalid_failed_requests} failed requests with output tokens'
    })

    # Rule 2: total_tokens should equal input + output tokens
    invalid_totals = df.filter(
        col('total_tokens') != (col('input_tokens') + col('output_tokens'))
    ).count()

    results.append({
        'check_timestamp': datetime.now(),
        'table_name': table_name,
        'check_category': 'business_rule',
        'check_name': 'token_sum_check',
        'status': 'PASS' if invalid_totals == 0 else 'FAIL',
        'records_checked': total_count,
        'records_failed': invalid_totals,
        'failure_rate_pct': round(invalid_totals / total_count * 100, 2),
        'details': f'{invalid_totals} records where total_tokens != input + output'
    })

    return results

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run All Data Quality Checks

# COMMAND ----------

# Collect all results
all_results = []

# Define critical columns
critical_columns = ['request_id', 'timestamp', 'model', 'use_case', 'total_tokens']

# Run all checks
print("🔍 Running data quality checks...\n")

all_results.extend(check_null_values(silver_df, 'llm_interactions_silver', critical_columns))
all_results.extend(check_value_ranges(silver_df, 'llm_interactions_silver'))
all_results.extend(check_referential_integrity(silver_df, 'llm_interactions_silver'))
all_results.extend(check_duplicates(silver_df, 'llm_interactions_silver', 'request_id'))
all_results.extend(check_business_rules(silver_df, 'llm_interactions_silver'))

# Convert to DataFrame
dq_results_df = spark.createDataFrame(all_results)

# Display results
print("\n" + "="*100)
print("📋 DATA QUALITY CHECK RESULTS")
print("="*100 + "\n")

dq_results_df.orderBy("check_category", "check_name").show(50, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Summary Statistics

# COMMAND ----------

# Summary by status
print("\n📊 Summary by Status:")
print("="*60)
dq_results_df.groupBy("status").count().orderBy("status").show()

# Summary by category
print("\n📊 Summary by Category:")
print("="*60)
dq_results_df.groupBy("check_category", "status").count() \
    .orderBy("check_category", "status").show(truncate=False)

# Failed checks
failed_checks = dq_results_df.filter(col("status") == "FAIL")
if failed_checks.count() > 0:
    print("\n⚠️  FAILED CHECKS:")
    print("="*60)
    failed_checks.select("check_name", "records_failed", "details").show(truncate=False)
else:
    print("\n✅ All critical checks passed!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Save Data Quality Results

# COMMAND ----------

# Save to Delta table for historical tracking
dq_results_df.write.format("delta") \
    .mode("append") \
    .saveAsTable("data_quality_results")

print("✅ Data quality results saved to 'data_quality_results' table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Data Profiling

# COMMAND ----------

# Statistical profile of numeric columns
print("\n📈 Statistical Profile:")
print("="*100)

silver_df.select(
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "latency_ms",
    "cost_usd"
).summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max").show()

# COMMAND ----------

# Cardinality check
print("\n🔢 Cardinality Analysis:")
print("="*60)

cardinality_df = spark.createDataFrame([
    ("model", silver_df.select("model").distinct().count()),
    ("use_case", silver_df.select("use_case").distinct().count()),
    ("department", silver_df.select("department").distinct().count()),
    ("user_id", silver_df.select("user_id").distinct().count()),
    ("date", silver_df.select("date").distinct().count())
], ["column_name", "distinct_count"])

cardinality_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Completeness Score

# COMMAND ----------

# Calculate overall data quality score
total_checks = dq_results_df.count()
passed_checks = dq_results_df.filter(col("status") == "PASS").count()
warning_checks = dq_results_df.filter(col("status") == "WARNING").count()
failed_checks = dq_results_df.filter(col("status") == "FAIL").count()

quality_score = (passed_checks + (warning_checks * 0.5)) / total_checks * 100

print("\n" + "="*60)
print("🎯 OVERALL DATA QUALITY SCORE")
print("="*60)
print(f"Total Checks:    {total_checks}")
print(f"Passed:          {passed_checks} ({passed_checks/total_checks*100:.1f}%)")
print(f"Warnings:        {warning_checks} ({warning_checks/total_checks*100:.1f}%)")
print(f"Failed:          {failed_checks} ({failed_checks/total_checks*100:.1f}%)")
print(f"\nQuality Score:   {quality_score:.1f}%")
print("="*60 + "\n")

if quality_score >= 95:
    print("✅ Excellent data quality!")
elif quality_score >= 85:
    print("⚠️  Good data quality with minor issues")
else:
    print("❌ Data quality needs improvement")
