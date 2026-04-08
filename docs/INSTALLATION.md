# Installation Guide

## Prerequisites

### 1. Microsoft Fabric Access

**Option A: Free Trial (60 days)**
1. Visit [https://app.fabric.microsoft.com/](https://app.fabric.microsoft.com/)
2. Sign in with Microsoft account
3. Click "Start Trial" button
4. You get full Fabric capacity for 60 days

**Option B: Microsoft 365 Developer Program**
1. Join at [https://developer.microsoft.com/en-us/microsoft-365/dev-program](https://developer.microsoft.com/en-us/microsoft-365/dev-program)
2. Get free M365 E5 subscription
3. Includes Fabric trial
4. Renewable every 90 days

### 2. Local Development Environment

```bash
# Python 3.11 or higher
python --version

# Install required packages
pip install pandas
```

## Step-by-Step Setup

### Step 1: Clone Repository

```bash
git clone https://github.com/Akhila0678/fabric-llm-analytics.git
cd fabric-llm-analytics
```

### Step 2: Generate Sample Data

```bash
python generate_llm_logs.py
```

**Expected Output:**
- `llm_logs.csv` - 5,000 records
- `llm_logs.json` - Alternative format
- Console output showing statistics

### Step 3: Create Fabric Workspace

1. Open [Microsoft Fabric Portal](https://app.fabric.microsoft.com/)
2. Click **Workspaces** in left navigation
3. Click **+ New workspace**
4. Configure:
   - **Name**: `LLM-Analytics-Lakehouse`
   - **Description**: "Lakehouse for LLM API analytics"
   - **License mode**: Trial
5. Click **Apply**

### Step 4: Create Lakehouse

1. In your new workspace, click **+ New**
2. Select **Lakehouse**
3. Name: `LLM_Analytics_Lakehouse`
4. Click **Create**

You'll see the Lakehouse explorer with three sections:
- **Files**: For unstructured data (Bronze layer)
- **Tables**: For Delta Lake tables (Silver/Gold layers)
- **Schemas**: For organizing tables

### Step 5: Upload Bronze Data

1. In Lakehouse explorer, click **Files**
2. Click **...** (More options) → **New subfolder**
3. Name: `bronze`
4. Navigate into `bronze` folder
5. Create another subfolder: `llm_logs`
6. Navigate to `bronze/llm_logs`
7. Click **Upload** → **Upload files**
8. Select `llm_logs.csv` from your local machine
9. Wait for upload to complete

### Step 6: Upload Notebooks

#### Method 1: Import from Local Files

1. In workspace, click **+ New** → **Import notebook**
2. Select `notebooks/01_Bronze_to_Silver.py`
3. Repeat for other notebooks:
   - `02_Silver_to_Gold.py`
   - `03_Data_Quality.py`

#### Method 2: Create and Copy-Paste

1. Click **+ New** → **Notebook**
2. Name it (e.g., `01_Bronze_to_Silver`)
3. Delete default cell
4. Copy content from local `.py` file
5. Paste into notebook
6. Save

### Step 7: Attach Lakehouse to Notebooks

For each notebook:
1. Open the notebook
2. Click **Add** in the left pane
3. Select **Existing lakehouse**
4. Choose `LLM_Analytics_Lakehouse`
5. Click **Add**

This allows notebooks to access the data.

### Step 8: Execute Notebooks

#### Notebook 1: Bronze to Silver

1. Open `01_Bronze_to_Silver`
2. Click **Run all** button
3. Watch cells execute sequentially
4. Verify output shows:
   - ✅ Bronze records loaded
   - ✅ Data quality checks passed
   - ✅ Silver table created

**Expected time:** 2-3 minutes

#### Notebook 2: Silver to Gold

1. Open `02_Silver_to_Gold`
2. Click **Run all**
3. Verify all Gold tables are created:
   - `llm_daily_metrics_gold`
   - `llm_model_performance_gold`
   - `llm_dept_usage_gold`
   - `llm_hourly_trends_gold`
   - `llm_use_case_metrics_gold`

**Expected time:** 3-4 minutes

#### Notebook 3: Data Quality

1. Open `03_Data_Quality`
2. Click **Run all**
3. Review data quality score
4. Verify all checks passed

**Expected time:** 2-3 minutes

### Step 9: Verify Tables

1. Return to Lakehouse view
2. Click **Tables** section
3. You should see:
   - `llm_interactions_silver`
   - `llm_daily_metrics_gold`
   - `llm_model_performance_gold`
   - `llm_dept_usage_gold`
   - `llm_hourly_trends_gold`
   - `llm_use_case_metrics_gold`
   - `data_quality_results`

### Step 10: Query Data

1. Click any table to preview
2. Or create a new notebook:

```python
# Query Silver table
df = spark.table("llm_interactions_silver")
df.show(10)

# Check record count
print(f"Total records: {df.count()}")

# Query Gold metrics
gold_df = spark.table("llm_daily_metrics_gold")
gold_df.show()
```

## Troubleshooting

### Issue: "File not found" error

**Solution:**
- Verify file path in Bronze layer: `Files/bronze/llm_logs/llm_logs.csv`
- Check case sensitivity
- Ensure lakehouse is attached to notebook

### Issue: "Table not found" error

**Solution:**
- Verify previous notebooks ran successfully
- Check table names (case-sensitive)
- Refresh Tables pane in Lakehouse

### Issue: Notebook cells fail

**Solution:**
- Ensure lakehouse is attached
- Check Spark session is active (green indicator)
- Try restarting notebook kernel
- Verify trial capacity is active

### Issue: Upload fails

**Solution:**
- Check file size (< 100MB for trial)
- Verify workspace has capacity
- Try uploading in smaller batches

## Validation Checklist

- [ ] Python 3.11+ installed
- [ ] Fabric trial activated
- [ ] Workspace created
- [ ] Lakehouse created
- [ ] Sample data generated
- [ ] CSV uploaded to Bronze layer
- [ ] All notebooks uploaded
- [ ] Lakehouse attached to notebooks
- [ ] All notebooks executed successfully
- [ ] All tables visible in Lakehouse
- [ ] Can query tables

## Next Steps

After successful installation:

1. **Explore Data**: Query tables and understand the schema
2. **Customize**: Modify notebooks for your use cases
3. **Visualize**: Connect Power BI to Gold tables
4. **Automate**: Set up pipelines for scheduled refresh
5. **Extend**: Add new transformations and metrics

## Additional Resources

- [Microsoft Fabric Quickstart](https://learn.microsoft.com/en-us/fabric/get-started/end-to-end-tutorials)
- [Lakehouse Tutorial](https://learn.microsoft.com/en-us/fabric/data-engineering/tutorial-lakehouse-introduction)
- [PySpark Reference](https://spark.apache.org/docs/latest/api/python/)

## Support

If you encounter issues:

1. Check [Microsoft Fabric Community](https://community.fabric.microsoft.com/)
2. Review [documentation](https://learn.microsoft.com/en-us/fabric/)
3. Open an issue in this GitHub repository
