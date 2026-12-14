# Task 6 – CI/CD for Azure Data Engineering (Real Project Simulation)

## Overview

This document covers the full CI/CD strategy for Azure Databricks notebooks and ADF pipelines, including Git integration, branching strategy, PR process, and environment parameterization.

---

## 1. Store Notebooks in Git

### Repository Structure

```
azure-data-platform/
├── notebooks/
│   ├── bronze/
│   │   └── ingest_raw_to_bronze.py
│   ├── silver/
│   │   └── transform_bronze_to_silver.py
│   └── gold/
│       └── build_gold_aggregations.py
├── adf/
│   └── pipelines/
│       └── daily_sales_pipeline.json
├── configs/
│   ├── dev.json
│   ├── test.json
│   └── prod.json
├── tests/
│   └── test_transformations.py
└── README.md
```

### Databricks Git Integration

1. In Databricks workspace → **Settings → Git Integration**
2. Connect to GitHub/Azure DevOps with a Personal Access Token
3. Clone repo: `https://github.com/org/azure-data-platform`
4. Notebooks are stored as `.py` files with `# Databricks notebook source` header

### ADF Git Integration

1. In ADF Studio → **Manage → Git configuration**
2. Select **Azure DevOps Git** or **GitHub**
3. Set:
   - Repository: `azure-data-platform`
   - Collaboration branch: `main`
   - Publish branch: `adf_publish`
   - Root folder: `/adf`

---

## 2. Branching Strategy

### Branch Model (GitFlow adapted for Data Engineering)

```
main          ← Production-ready, protected
│
├── develop   ← Integration branch, merged into main via PR
│
├── feature/  ← New features / notebooks
│   └── feature/gold-layer-kpis
│
├── hotfix/   ← Urgent production fixes
│   └── hotfix/fix-null-handling
│
└── release/  ← Staging before prod promotion
    └── release/v1.2.0
```

### Branch Naming Conventions

| Type      | Pattern                         | Example                          |
|-----------|---------------------------------|----------------------------------|
| Feature   | `feature/<ticket>-<description>`| `feature/DE-101-silver-dedup`    |
| Bugfix    | `bugfix/<ticket>-<description>` | `bugfix/DE-202-schema-drift-fix` |
| Hotfix    | `hotfix/<description>`          | `hotfix/null-sales-amount`       |
| Release   | `release/vX.Y.Z`               | `release/v1.3.0`                 |

### Branch Protection Rules (GitHub / Azure DevOps)

```yaml
# .github/branch-protection (conceptual config)
main:
  require_pull_request_reviews: true
  required_approving_review_count: 2
  dismiss_stale_reviews: true
  require_status_checks:
    - "unit-tests"
    - "data-quality-checks"
  restrict_pushes: true   # Only via PR

develop:
  require_pull_request_reviews: true
  required_approving_review_count: 1
  require_status_checks:
    - "unit-tests"
```

---

## 3. PR Approval Process

### Pull Request Template

```markdown
## Description
<!-- What does this PR do? -->

## Type of Change
- [ ] New feature (Bronze/Silver/Gold notebook)
- [ ] Bug fix
- [ ] Performance optimization
- [ ] ADF pipeline change
- [ ] Config / environment change

## Checklist
- [ ] Code runs on Dev environment without errors
- [ ] Unit tests added/updated
- [ ] Data quality checks pass
- [ ] No hardcoded credentials or storage paths
- [ ] Parameterized for Dev/Test/Prod
- [ ] Notebook documented with comments
- [ ] Schema changes documented

## Test Evidence
<!-- Attach screenshots of Databricks job run, ADF pipeline run, data quality results -->

## Reviewers
@data-lead @senior-engineer
```

### CI Pipeline (GitHub Actions / Azure DevOps)

```yaml
# .github/workflows/ci.yml
name: Data Platform CI

on:
  pull_request:
    branches: [main, develop]

jobs:
  lint-and-test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3

      - name: Set up Python
        uses: actions/setup-python@v4
        with:
          python-version: '3.10'

      - name: Install dependencies
        run: pip install pyspark pytest great-expectations

      - name: Run unit tests
        run: pytest tests/ -v

      - name: Validate ADF pipeline JSON
        run: python scripts/validate_adf_json.py

      - name: Check for hardcoded secrets
        run: grep -r "accountKey\|password\|secret" notebooks/ && exit 1 || echo "No secrets found"

  deploy-to-dev:
    needs: lint-and-test
    if: github.base_ref == 'develop'
    runs-on: ubuntu-latest
    steps:
      - name: Deploy notebooks to Databricks Dev
        run: |
          databricks workspace import_dir notebooks/ /Shared/dev/ --overwrite
        env:
          DATABRICKS_HOST: ${{ secrets.DEV_DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DEV_DATABRICKS_TOKEN }}
```

---

## 4. Environment Parameterization

### Config Files by Environment

```json
// configs/dev.json
{
  "environment": "dev",
  "storage_account": "adlsdevstore",
  "container": "data-dev",
  "bronze_path": "abfss://data-dev@adlsdevstore.dfs.core.windows.net/bronze/",
  "silver_path": "abfss://data-dev@adlsdevstore.dfs.core.windows.net/silver/",
  "gold_path":   "abfss://data-dev@adlsdevstore.dfs.core.windows.net/gold/",
  "databricks_cluster_id": "0101-xxxxxx-devcluster",
  "log_level": "DEBUG",
  "adf_trigger_enabled": false
}
```

```json
// configs/prod.json
{
  "environment": "prod",
  "storage_account": "adlsprodstore",
  "container": "data-prod",
  "bronze_path": "abfss://data-prod@adlsprodstore.dfs.core.windows.net/bronze/",
  "silver_path": "abfss://data-prod@adlsprodstore.dfs.core.windows.net/silver/",
  "gold_path":   "abfss://data-prod@adlsprodstore.dfs.core.windows.net/gold/",
  "databricks_cluster_id": "0202-xxxxxx-prodcluster",
  "log_level": "INFO",
  "adf_trigger_enabled": true
}
```

### Parameterized Notebook Pattern

```python
# Databricks notebook source
# notebooks/silver/transform_bronze_to_silver.py

# COMMAND ----------
# MAGIC %md ## Silver Layer Transformation — Parameterized

# COMMAND ----------
import json
from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime

# Read environment from ADF widget (passed at runtime)
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("run_date", datetime.today().strftime('%Y-%m-%d'))

env      = dbutils.widgets.get("env")
run_date = dbutils.widgets.get("run_date")

# Load config
with open(f"/dbfs/configs/{env}.json") as f:
    config = json.load(f)

bronze_path = config["bronze_path"]
silver_path = config["silver_path"]
log_level   = config["log_level"]

print(f"[{log_level}] Running Silver transform | env={env} | date={run_date}")

# COMMAND ----------
# Read from Bronze (Delta)
df_bronze = spark.read.format("delta").load(f"{bronze_path}sales/{run_date}/")

# COMMAND ----------
# Silver transformations
df_silver = (
    df_bronze
    .dropDuplicates(["order_id"])
    .filter(F.col("sales_amount").isNotNull())
    .withColumn("sales_amount", F.col("sales_amount").cast(DoubleType()))
    .withColumn("order_date",   F.to_date(F.col("order_date"), "yyyy-MM-dd"))
    .withColumn("region",       F.upper(F.trim(F.col("region"))))
    .withColumn("processed_ts", F.current_timestamp())
    .withColumn("env",          F.lit(env))
)

# COMMAND ----------
# Write to Silver (Delta merge / upsert)
from delta.tables import DeltaTable

silver_table_path = f"{silver_path}sales/"

if DeltaTable.isDeltaTable(spark, silver_table_path):
    delta_table = DeltaTable.forPath(spark, silver_table_path)
    delta_table.alias("target").merge(
        df_silver.alias("source"),
        "target.order_id = source.order_id"
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()
    print(f"[{log_level}] Upsert complete into Silver")
else:
    df_silver.write.format("delta").partitionBy("order_date").save(silver_table_path)
    print(f"[{log_level}] Initial write to Silver complete")

# COMMAND ----------
dbutils.notebook.exit(f"SUCCESS|env={env}|date={run_date}|rows={df_silver.count()}")
```

### ADF Pipeline Parameterization

```json
// Snippet from ADF pipeline JSON showing parameterized Notebook Activity
{
  "name": "Run_Silver_Notebook",
  "type": "DatabricksNotebook",
  "typeProperties": {
    "notebookPath": "/Shared/silver/transform_bronze_to_silver",
    "baseParameters": {
      "env":      { "value": "@pipeline().parameters.environment", "type": "Expression" },
      "run_date": { "value": "@formatDateTime(pipeline().parameters.run_date, 'yyyy-MM-dd')", "type": "Expression" }
    }
  }
}
```

---

## 5. Deployment Promotion Flow

```
Developer → feature branch
    ↓  PR + review
develop branch → CI tests → Deploy to DEV
    ↓  PR + 2 approvals + QA sign-off
release/vX.Y.Z → Deploy to TEST
    ↓  Smoke tests pass
main → Deploy to PROD (ADF trigger enabled)
```

---

## Summary

| Area | Tool / Approach |
|---|---|
| Source Control | Azure DevOps Git / GitHub |
| Branching | GitFlow (main / develop / feature / hotfix) |
| PR Reviews | Min. 1–2 approvers, protected branches |
| CI Automation | GitHub Actions / Azure Pipelines |
| Environment Configs | JSON files per env (dev/test/prod) |
| Notebook Params | `dbutils.widgets` + ADF pipeline parameters |
| Secret Management | Azure Key Vault (no secrets in code) |
| Deployment | Databricks CLI / REST API per environment |
