# Day 3 — Bronze Layer Ingestion

## PharmaFlow | Azure Data Engineering Project

**Phase:** Data Ingestion — Bronze Layer  
**Platform:** Azure Databricks, PySpark, Delta Lake, Unity Catalog, ADLS Gen2  
**Status:** Completed

---

## 1. Objective

The objective of Day 3 was to implement the Bronze ingestion layer of PharmaFlow.

We ingested the synthetic CSV datasets generated on Day 2 from the ADLS Gen2 landing container into managed Delta tables registered in Unity Catalog.

The Bronze layer preserves source data while adding ingestion metadata for traceability, auditing, and operational monitoring.

### Architecture

ADLS Gen2 Landing → Databricks PySpark → Bronze Delta Tables → Unity Catalog

**Source:** ADLS Gen2 landing container  
**Processing:** Azure Databricks with PySpark  
**Storage format:** Delta Lake  
**Catalog:** `pharmaflow_dev`  
**Schema:** `bronze`

---

## 2. Source Data

We ingested ten datasets generated during Day 2.

### Master datasets

| Dataset | Records |
|---|---:|
| Products | 10,000 |
| Suppliers | 500 |
| Stores | 100 |
| Warehouses | 10 |
| **Total** | **10,610** |

### Transactional datasets

| Dataset | Records |
|---|---:|
| Inventory | 100,000 |
| Sales | 250,000 |
| Purchase Orders | 20,000 |
| Purchase Order Lines | 60,000 |
| Goods Receipts | 25,000 |
| Product Price History | 30,000 |
| **Total** | **485,000** |

**Expected total records: 495,610**

### Landing paths

Master data:

`abfss://landing@stpharmaflowdev276499.dfs.core.windows.net/vendor_erp/master_data/ingestion_date=2026-12-04/run_id=20261204T233738_941a04ac/`

Transactional data:

`abfss://landing@stpharmaflowdev276499.dfs.core.windows.net/vendor_erp/transactional_data/ingestion_date=2026-12-05/run_id=20261205T000255_6257457e/`

Each dataset has its own directory containing its CSV file.

---

## 3. Notebook Structure

Notebook:

`databricks/notebooks/day03_bronze_ingestion`

The notebook was organized into these stages:

1. Configuration and source paths
2. Explicit PySpark schema definitions
3. Recursive CSV file discovery
4. Bronze ingestion function
5. Ingestion of all ten datasets
6. Audit logging
7. Record reconciliation
8. Data and metadata verification

---

## 4. Configuration

The notebook defines the project catalog, Bronze schema, storage account identifier, landing paths, and source run IDs.

Example:

```python
CATALOG = "pharmaflow_dev"
BRONZE_SCHEMA = "bronze"
OPS_SCHEMA = "ops"

STORAGE_ACCOUNT = "stpharmaflowdev276499"

LANDING_ROOT = (
    f"abfss://landing@{STORAGE_ACCOUNT}.dfs.core.windows.net"
)
```

The master and transactional run IDs identify the corresponding Day 2 ingestion batches.

The notebook selects the required catalog and schema:

```python
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {BRONZE_SCHEMA}")
```

### Authentication

Authentication uses the Unity Catalog storage credential backed by the Azure Access Connector's managed identity.

No storage account keys, SAS tokens, passwords, or Databricks personal access tokens are hardcoded in the ingestion code.

---

## 5. Explicit Schema Definition

We defined PySpark schemas for all ten datasets using `StructType` and `StructField`.

Example:

```python
product_schema = T.StructType([
    T.StructField("product_id", T.StringType(), False),
    T.StructField("sku", T.StringType(), True),
    T.StructField("barcode", T.StringType(), True),
    T.StructField("product_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("manufacturer", T.StringType(), True),
    T.StructField("supplier_id", T.StringType(), True),
    T.StructField("unit_cost", T.DoubleType(), True),
    T.StructField("list_price", T.DoubleType(), True),
    T.StructField("currency", T.StringType(), True),
    T.StructField("prescription_required", T.BooleanType(), True),
    T.StructField("product_status", T.StringType(), True),
    T.StructField("effective_from", T.StringType(), True),
    T.StructField("created_at", T.StringType(), True),
    T.StructField("source_system", T.StringType(), True)
])
```

### Why explicit schemas?

Using explicit schemas instead of schema inference provides:

- Consistent data types.
- Predictable ingestion behavior.
- Better control over source structure.
- Reduced dependency on Spark's type inference.
- Earlier detection of malformed input when using `FAILFAST`.

The ingestion function uses the appropriate schema for each dataset.

---

## 6. Recursive File Discovery

We implemented file discovery to locate CSV files inside the landing directory.

This helps the ingestion process identify source files without manually specifying every CSV filename.

The resulting source paths are stored in `SOURCE_PATHS`, keyed by dataset name.

This separates source discovery from ingestion logic.

---

## 7. Bronze Ingestion Function

The main reusable function is:

```python
ingest_to_bronze(
    dataset_name,
    source_path,
    run_id,
    ingestion_date
)
```

### Step 1: Read source CSV

```python
source_df = (
    spark.read.format("csv")
    .option("header", True)
    .option("mode", "FAILFAST")
    .schema(BRONZE_SCHEMAS[dataset_name])
    .load(source_path)
)
```

Important options:

| Option | Purpose |
|---|---|
| `header=True` | Uses the first row as column names |
| `mode=FAILFAST` | Fails when Spark encounters malformed CSV records |
| `schema()` | Applies the predefined schema |
| `load()` | Reads the source path |

### Step 2: Count source records

```python
source_count = source_df.count()
```

We use this count later for source-to-target reconciliation.

### Step 3: Add ingestion metadata

```python
bronze_df = (
    source_df
    .withColumn(
        "_source_file",
        F.col("_metadata.file_path")
    )
    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )
    .withColumn(
        "_ingestion_date",
        F.lit(ingestion_date)
    )
    .withColumn(
        "_run_id",
        F.lit(run_id)
    )
)
```

### Understanding the metadata columns

| Column | Purpose |
|---|---|
| `_source_file` | Identifies the original source file |
| `_ingestion_timestamp` | Records when the data was ingested |
| `_ingestion_date` | Identifies the ingestion batch date |
| `_run_id` | Identifies the source ingestion run |

These columns support lineage, auditing, troubleshooting, and batch-level traceability.

### Step 4: Write to Delta

```python
target_table = (
    f"{CATALOG}.{BRONZE_SCHEMA}.{dataset_name}"
)

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)
```

This creates or replaces the corresponding Bronze table in Unity Catalog.

### Step 5: Validate target record count

```python
target_df = spark.table(target_table)
bronze_count = target_df.count()

if source_count != bronze_count:
    raise RuntimeError(
        f"Count mismatch for {dataset_name}"
    )
```

This ensures that the number of records read from the source matches the number written to the Bronze table.

---

## 8. Important Error Encountered: Unity Catalog and input_file_name()

During the first ingestion attempt, the notebook failed with:

```text
[UC_COMMAND_NOT_SUPPORTED.WITH_RECOMMENDATION]

The command(s): input_file_name
are not supported in Unity Catalog.

Please use _metadata.file_path instead.
```

### Root cause

The initial code used:

```python
F.input_file_name()
```

This function was not supported in the Unity Catalog environment used by our notebook.

### Resolution

We replaced it with:

```python
F.col("_metadata.file_path")
```

The corrected implementation:

```python
.withColumn(
    "_source_file",
    F.col("_metadata.file_path")
)
```

### Learning

Unity Catalog introduces additional restrictions and supported alternatives compared with some traditional Spark environments.

Always consider the execution environment when selecting Spark functions.

The `_metadata` column provides file-level metadata for supported file sources.

---

## 9. Audit Logging

After ingestion, we wrote ten audit records to:

`pharmaflow_dev.ops.bronze_ingestion_audit`

The audit records capture the ingestion results for the individual datasets.

**Execution result:**

```text
Audit records written: 10
Audit table: pharmaflow_dev.ops.bronze_ingestion_audit
```

Audit logging is important because a production pipeline must provide an execution history rather than simply writing data.

An operational audit table helps answer:

- Which datasets were processed?
- Which run processed them?
- How many records were read and written?
- Which datasets succeeded or failed?
- When did the ingestion take place?

---

## 10. Reconciliation and Validation

We performed reconciliation after ingestion.

### Validation checks

1. Verify that all ten Bronze tables exist.
2. Compare source and target record counts.
3. Verify the total record count.
4. Inspect the ingestion metadata.
5. Verify the audit records.

Expected total:

```text
495,610 records
```

We also inspected metadata using:

```sql
SELECT
    _run_id,
    _ingestion_date,
    COUNT(*) AS records,
    COUNT(DISTINCT _source_file) AS source_files
FROM pharmaflow_dev.bronze.sales
GROUP BY
    _run_id,
    _ingestion_date;
```

This query helps verify the relationship between the ingestion batch and the source files.

---

## 11. Important Design Decisions and Limitations

### A. Why Delta Lake?

Delta Lake provides:

- ACID transactions.
- Transaction history.
- Schema enforcement.
- Schema evolution support.
- Reliable table writes.
- Time travel capabilities.

These capabilities make it suitable for the Bronze layer.

### B. Why overwrite mode?

We used:

```python
.mode("overwrite")
```

This is appropriate for the initial snapshot ingestion performed during Day 3.

Rerunning the same snapshot replaces the table contents instead of appending duplicate rows.

**Important:** Overwrite is not a complete incremental ingestion or idempotency strategy. Future incremental pipelines will need batch identification, watermarks, deduplication, and controlled Delta MERGE operations.

### C. Why separate ingestion metadata?

Source data alone does not explain how it entered the lakehouse.

Ingestion metadata allows us to trace records to their source file and processing run.

### D. Current audit limitation

The current notebook writes the audit records after the ingestion loop.

For a production implementation, audit logging should also capture individual dataset failures and partial pipeline execution. A failure halfway through ingestion must not leave us without an operational record of what happened.

---

## 12. Production Improvements to Implement Later

The Day 3 implementation is a foundational batch ingestion pipeline. The following improvements are planned for later days:

| Improvement | Purpose |
|---|---|
| Metadata-driven ingestion | Avoid hardcoding every dataset |
| Incremental loading | Process only new or changed records |
| Watermark management | Track source progress |
| Delta MERGE | Handle inserts and updates |
| Quarantine handling | Isolate invalid records |
| Retry and error handling | Improve pipeline resilience |
| ADF orchestration | Automate ingestion execution |
| Structured audit logging | Capture successes, failures, and durations |
| Schema evolution | Handle controlled source changes |

---

## 13. Day 3 Deliverables

- [x] Configured ADLS landing source paths.
- [x] Defined explicit PySpark schemas.
- [x] Implemented recursive CSV file discovery.
- [x] Built a reusable Bronze ingestion function.
- [x] Added source-file lineage.
- [x] Added ingestion timestamp, date, and run ID.
- [x] Created Delta Bronze tables.
- [x] Implemented source-to-target count validation.
- [x] Wrote ten audit records.
- [x] Completed reconciliation and metadata checks.

### Final result

**10 datasets | 495,610 expected records | 10 audit records**

Day 3 established the initial Bronze ingestion capability for PharmaFlow.

---

## 14. Key Interview Questions

**Q1. What is the Bronze layer?**

The Bronze layer stores raw source data in its initial ingested form, with additional technical metadata for traceability and operational monitoring.

**Q2. Why did you use an explicit schema?**

To control data types, improve consistency, and avoid relying on automatic schema inference.

**Q3. What is the purpose of `_metadata.file_path`?**

It captures the source file path, allowing us to trace ingested records back to their original files.

**Q4. Why did you use Delta Lake?**

Delta Lake provides ACID transactions, schema enforcement, transaction history, and reliable data writes.

**Q5. Is overwrite mode suitable for incremental ingestion?**

Not generally. Overwrite was used for the initial snapshot. Incremental ingestion requires a controlled strategy such as watermarks, deduplication, and Delta MERGE.

**Q6. How did you validate ingestion completeness?**

By comparing source and target record counts and checking the audit records and ingestion metadata.

**Q7. What would you improve for production?**

I would introduce metadata-driven ingestion, incremental loading, failure-aware audit logging, quarantine handling, retry policies, and ADF orchestration.

---

## 15. Git Commit

Suggested commit message:

```bash
git add databricks/notebooks/ docs/
git commit -m "feat(day03): implement bronze ingestion with audit logging"
git push origin main
```

**Suggested notes location:**

`docs/day-wise-notes/DAY-03-bronze-ingestion.md`
