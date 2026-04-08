# LLM Analytics Lakehouse - Microsoft Fabric

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft-Fabric-orange.svg)](https://www.microsoft.com/en-us/microsoft-fabric)

> Production-ready data lakehouse built on Microsoft Fabric demonstrating Bronze/Silver/Gold medallion architecture for analyzing LLM API interactions at scale.

## 🎯 Project Overview

This project implements an end-to-end data lakehouse solution using **Microsoft Fabric** to analyze LLM (Large Language Model) API usage patterns. It showcases modern data engineering practices including medallion architecture, Delta Lake ACID transactions, PySpark transformations, and comprehensive data quality frameworks.

### Business Use Case

Track and optimize LLM API costs, performance, and usage across different:
- **Models**: GPT-4, GPT-3.5 Turbo, Claude Sonnet, Claude Opus
- **Use Cases**: Code generation, document Q&A, summarization, translation, chat
- **Departments**: Engineering, Product, Sales, Support, Data Science

## 🏗️ Architecture

### Medallion Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Microsoft Fabric                         │
├─────────────────────────────────────────────────────────────────┤
│  Bronze Layer (Raw)                                             │
│  └─ Files/bronze/llm_logs/*.csv                                 │
│      └─ Raw LLM API interaction logs                            │
├─────────────────────────────────────────────────────────────────┤
│  Silver Layer (Cleansed)                                        │
│  └─ Tables/llm_interactions_silver                              │
│      └─ Validated, type-cast, partitioned Delta table           │
├─────────────────────────────────────────────────────────────────┤
│  Gold Layer (Aggregated)                                        │
│  ├─ Tables/llm_daily_metrics_gold                               │
│  ├─ Tables/llm_model_performance_gold                           │
│  ├─ Tables/llm_dept_usage_gold                                  │
│  └─ Tables/llm_hourly_trends_gold                               │
└─────────────────────────────────────────────────────────────────┘
```

### Data Flow

1. **Ingestion**: CSV files uploaded to Bronze layer (OneLake storage)
2. **Transformation**: PySpark notebooks read, validate, transform data
3. **Cleansing**: Write to Silver Delta tables with partitioning
4. **Aggregation**: Create analytics-ready Gold tables
5. **Quality**: Data quality framework validates all layers
6. **Consumption**: Power BI connects to Gold tables for visualization

## 📊 Features

### ✅ Core Capabilities

- **Medallion Architecture**: Bronze → Silver → Gold data layers
- **Delta Lake**: ACID transactions, time travel, schema evolution
- **OneLake Integration**: Unified data lake storage
- **PySpark Processing**: Scalable data transformations
- **Data Quality Framework**: Automated validation checks
- **Dimensional Modeling**: Fact and dimension tables for analytics
- **Incremental Loading**: Efficient data refresh patterns
- **Partitioning Strategy**: Optimized for query performance

### 📈 Analytics Capabilities

- **Cost Analysis**: Track spending by model, department, use case
- **Performance Monitoring**: Latency percentiles (P50, P95, P99)
- **Usage Patterns**: Hourly trends, department adoption
- **Success Metrics**: Request success rates, error tracking
- **User Analytics**: Unique users, requests per user

## 🚀 Quick Start

### Prerequisites

- **Microsoft Fabric** trial account ([Sign up](https://app.fabric.microsoft.com/))
- **Python 3.11+** with pandas
- **Git** for version control

### Step 1: Generate Sample Data

```bash
# Clone repository
git clone https://github.com/Akhila0678/fabric-llm-analytics.git
cd fabric-llm-analytics

# Install dependencies
pip install pandas

# Generate sample LLM logs
python generate_llm_logs.py
```

This creates:
- `llm_logs.csv` (5,000 records for upload to Fabric)
- `llm_logs.json` (alternative format)

### Step 2: Set Up Fabric Workspace

1. Go to [Microsoft Fabric Portal](https://app.fabric.microsoft.com/)
2. Create new workspace: `LLM-Analytics-Lakehouse`
3. Enable Fabric trial capacity

### Step 3: Create Lakehouse

1. In workspace, click **+ New** → **Lakehouse**
2. Name: `LLM_Analytics_Lakehouse`
3. Create folder structure:
   - Navigate to **Files**
   - Create subfolder: `bronze/llm_logs`
   - Upload `llm_logs.csv`

### Step 4: Run Notebooks

1. Upload notebooks from `/notebooks` folder to Fabric
2. Execute in order:
   - `01_Bronze_to_Silver.py` - Data cleansing and validation
   - `02_Silver_to_Gold.py` - Aggregations and analytics
   - `03_Data_Quality.py` - Quality checks and profiling

### Step 5: Explore Data

```sql
-- Query Silver table
SELECT * FROM llm_interactions_silver LIMIT 10;

-- Daily metrics
SELECT date, model, total_requests, total_cost_usd
FROM llm_daily_metrics_gold
ORDER BY date DESC;

-- Model performance comparison
SELECT model, total_requests, success_rate_pct, avg_latency_ms, cost_per_1k_tokens
FROM llm_model_performance_gold
ORDER BY total_requests DESC;
```

## 📁 Project Structure

```
fabric-llm-analytics/
├── README.md                          # This file
├── generate_llm_logs.py               # Data generator script
├── notebooks/
│   ├── 01_Bronze_to_Silver.py         # Data cleansing notebook
│   ├── 02_Silver_to_Gold.py           # Aggregation notebook
│   └── 03_Data_Quality.py             # Quality framework notebook
├── docs/
│   ├── architecture.md                # Detailed architecture docs
│   └── data_dictionary.md             # Schema documentation
└── .gitignore
```

## 📋 Data Model

### Silver Layer: `llm_interactions_silver`

| Column | Type | Description |
|--------|------|-------------|
| request_id | STRING | Unique request identifier |
| timestamp | TIMESTAMP | Request timestamp |
| date | DATE | Partition key |
| model | STRING | LLM model used |
| use_case | STRING | Application use case |
| department | STRING | Requesting department |
| user_id | STRING | User identifier |
| input_tokens | INT | Input token count |
| output_tokens | INT | Output token count |
| total_tokens | INT | Total tokens processed |
| latency_ms | DOUBLE | Request latency in ms |
| cost_usd | DOUBLE | Request cost in USD |
| success | BOOLEAN | Success flag |
| error_type | STRING | Error type if failed |

### Gold Layer: `llm_daily_metrics_gold`

| Column | Type | Description |
|--------|------|-------------|
| date | DATE | Partition key |
| model | STRING | LLM model |
| use_case | STRING | Use case category |
| department | STRING | Department |
| total_requests | LONG | Total API calls |
| successful_requests | LONG | Successful calls |
| success_rate_pct | DOUBLE | Success percentage |
| total_tokens | LONG | Total tokens processed |
| avg_latency_ms | DOUBLE | Average latency |
| p95_latency_ms | DOUBLE | 95th percentile latency |
| total_cost_usd | DOUBLE | Total cost |
| cost_per_1k_tokens | DOUBLE | Cost per 1K tokens |

## 🛠️ Technologies Used

| Technology | Purpose |
|------------|---------|
| **Microsoft Fabric** | Unified analytics platform |
| **OneLake** | Data lake storage |
| **Lakehouse** | Delta Lake tables |
| **Apache Spark** | Distributed data processing |
| **PySpark** | Data transformations |
| **Delta Lake** | ACID transactions, versioning |
| **Python** | Data generation, scripting |
| **Pandas** | Data manipulation |

## 🎓 Skills Demonstrated

### Data Engineering
- ✅ Medallion architecture (Bronze/Silver/Gold)
- ✅ ETL pipeline design and implementation
- ✅ Data quality framework development
- ✅ Dimensional and analytical data modeling
- ✅ Incremental data processing patterns
- ✅ Schema design and optimization

### Microsoft Fabric
- ✅ Lakehouse architecture
- ✅ OneLake data lake concepts
- ✅ Delta Lake table management
- ✅ Fabric notebooks with PySpark
- ✅ Workspace and capacity management

### Apache Spark
- ✅ PySpark DataFrame API
- ✅ Aggregations and window functions
- ✅ Partitioning strategies
- ✅ Performance optimization
- ✅ Data validation and cleansing

### Data Quality
- ✅ Automated validation checks
- ✅ Null value detection
- ✅ Range and integrity checks
- ✅ Business rule validation
- ✅ Data profiling and statistics

## 📊 Sample Insights

### Cost Analysis
- **Total Cost**: $487.32 across 5,000 requests
- **Average Cost per Request**: $0.0975
- **Most Expensive Model**: GPT-4 at $0.15/request
- **Cost per 1K Tokens**: $0.0234

### Performance Metrics
- **Average Latency**: 1,847ms
- **P95 Latency**: 4,532ms
- **Success Rate**: 95.2%
- **Peak Hour**: 2pm-3pm with 387 requests

### Usage Patterns
- **Top Department**: Engineering (1,245 requests)
- **Most Common Use Case**: Code generation (32%)
- **Active Users**: 50 unique users
- **Busiest Day**: Weekdays show 2.3x more usage

## 🔄 Next Steps & Enhancements

- [ ] Implement Dataflows Gen2 for automated ingestion
- [ ] Add Power BI semantic model and reports
- [ ] Set up scheduled refresh with pipelines
- [ ] Implement slowly changing dimensions (SCD Type 2)
- [ ] Add anomaly detection for cost spikes
- [ ] Create alerting for data quality failures
- [ ] Integrate with Azure Data Factory
- [ ] Add machine learning predictions for cost forecasting

## 📚 Learning Resources

### Microsoft Learn Modules
- [Get started with Microsoft Fabric](https://learn.microsoft.com/en-us/training/modules/get-started-fabric/)
- [Get started with lakehouses](https://learn.microsoft.com/en-us/training/modules/get-started-lakehouses/)
- [Use Apache Spark in Fabric](https://learn.microsoft.com/en-us/training/modules/use-apache-spark-work-files-lakehouse/)
- [Work with Delta Lake tables](https://learn.microsoft.com/en-us/training/modules/work-delta-lake-tables-fabric/)

### Documentation
- [Microsoft Fabric Documentation](https://learn.microsoft.com/en-us/fabric/)
- [Delta Lake Documentation](https://docs.delta.io/)
- [PySpark Documentation](https://spark.apache.org/docs/latest/api/python/)

## 👤 Author

**Akhila Gottipati**
- Email: akhilachowdary120@gmail.com
- LinkedIn: [linkedin.com/in/akhilag-98b97b282](https://www.linkedin.com/in/akhilag-98b97b282/)
- GitHub: [github.com/Akhila0678](https://github.com/Akhila0678)

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- Microsoft for providing Fabric trial access
- Delta Lake open-source community
- Apache Spark contributors

---

**⭐ If you find this project helpful, please give it a star!**

*Built with 💙 using Microsoft Fabric*
