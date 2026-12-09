# Day 03 — Bronze Layer Ingestion using PySpark and Delta Lake

**Project:** PharmaFlow — Enterprise Data Engineering Platform  
**Day:** 03  
**Source:** ADLS Gen2 Landing Layer  
**Processing Engine:** Azure Databricks / PySpark  
**Storage Format:** Delta Lake  
**Catalog:** Unity Catalog  
**Target Schema:** `pharmaflow_dev.bronze`  
**Audit Schema:** `pharmaflow_dev.ops`  
**Status:** Completed

---

# 1. Objective

The objective of Day 3 was to build the first ingestion layer of our PharmaFlow Lakehouse.

On Day 2, we generated synthetic master and transactional datasets and uploaded them to ADLS Gen2.

On Day 3, we consumed those files from the landing layer, converted them into structured Spark DataFrames using explicit schemas, and persisted them as Bronze Delta tables.

The architecture:

```text
Synthetic Data Generators
          |
          v
ADLS Gen2 - Landing
          |
          | CSV Files
          v
Azure Databricks
          |
          | PySpark
          | Explicit Schemas
          | Metadata Extraction
          | Validation
          v
Unity Catalog - Bronze
          |
          v
Delta Tables

Operational Metadata
          |
          v
Unity Catalog - Ops
          |
          v
Bronze Ingestion Audit
```

The key learning objective was to understand how raw files become governed, queryable Delta tables in an enterprise lakehouse.

# 2. Understanding the Bronze Layer

## 2.1 What is the Bronze Layer?

Bronze is the first data layer in the Medallion Architecture.

It stores source data in a structured and queryable form while retaining its original business meaning and source context.

The three main layers are:

| Layer | Responsibility |
|---|---|
| Bronze | Ingest source data with minimal transformation |
| Silver | Clean, validate, standardize and deduplicate |
| Gold | Create business-ready aggregates and analytical models |

### Why do we need Bronze?

Imagine a source system sends us 250,000 sales records.

If we immediately clean, deduplicate, standardize and aggregate those records, we lose the ability to distinguish what arrived from what our processing logic produced.

Bronze gives us a durable intermediate layer.

It provides:

- Source traceability.
- Historical ingestion records.
- Replayability.
- A consistent input for downstream processing.
- Separation between ingestion and business transformation.

### Our design principle

Bronze should preserve the source data as faithfully as practical.

We add operational metadata, but we avoid applying business transformations such as changing product categories, calculating sales metrics or removing duplicates.

Those operations belong in Silver and Gold.

# 3. Source Data Inventory

We consumed two groups of data generated on Day 2.

## 3.1 Master datasets

| Dataset | Records |
|---|---:|
| Products | 10,000 |
| Suppliers | 500 |
| Stores | 100 |
| Warehouses | 10 |
| **Total** | **10,610** |

## 3.2 Transactional datasets

| Dataset | Records |
|---|---:|
| Inventory | 100,000 |
| Sales | 250,000 |
| Purchase Orders | 20,000 |
| Purchase Order Lines | 60,000 |
| Goods Receipts | 25,000 |
| Product Price History | 30,000 |
| **Total** | **485,000** |

## 3.3 Total source volume

```text
Master records       = 10,610
Transactional records = 485,000
--------------------------------
Total                 = 495,610
```

We ingested 10 datasets containing 495,610 records.

### Why create multiple datasets?

A real enterprise data platform consumes multiple entities with different relationships and business purposes.

For example:

- Products describe the product master.
- Suppliers describe vendor information.
- Stores describe retail locations.
- Sales contain transactional events.
- Inventory contains stock positions.
- Purchase orders represent procurement activity.

Separating these datasets helps us model source systems and relationships properly.

# 4. Understanding ADLS Gen2 Landing Structure

We stored the input files in ADLS Gen2.

Storage account:

`stpharmaflowdev276499`

Container:

`landing`

Two ingestion roots were used.

### Master data

```text
landing/
└── vendor_erp/
    └── master_data/
        └── ingestion_date=2026-12-04/
            └── run_id=20261204T233738_941a04ac/
                ├── products/
                ├── suppliers/
                ├── stores/
                ├── warehouses/
                └── manifest.json
```

### Transactional data

```text
landing/
└── vendor_erp/
    └── transactional_data/
        └── ingestion_date=2026-12-05/
            └── run_id=20261205T000255_6257457e/
                ├── inventory/
                ├── sales/
                ├── purchase_orders/
                ├── purchase_order_lines/
                ├── goods_receipts/
                ├── product_price_history/
                └── manifest.json
```

### Why use ingestion_date?

The ingestion date tells us when a particular dataset entered the landing zone.

It is different from a business date.

For example, a sales record may represent a transaction from December 1 but arrive in the lake on December 5.

We should not confuse business event time with ingestion time.

### Why use run_id?

A run ID uniquely identifies an ingestion batch.

It helps with:

- Identifying the exact source files.
- Debugging failed ingestion.
- Replaying a particular batch.
- Comparing source and target records.
- Maintaining audit history.

The combination of ingestion date and run ID gives us an organized landing structure.

# 5. Unity Catalog and Schema Organization

Our target catalog:

`pharmaflow_dev`

Schemas:

```text
pharmaflow_dev
    |
    |-- bronze
    |-- silver
    |-- gold
    |-- ops
```

### Why use Unity Catalog?

Unity Catalog provides centralized governance for Databricks data assets.

It allows us to organize and control access to:

- Catalogs.
- Schemas.
- Tables.
- Volumes.
- External locations.
- Storage credentials.

For PharmaFlow, we separated the business data layers from operational metadata.

### Why create separate schemas?

| Schema | Purpose |
|---|---|
| bronze | Raw ingested Delta tables |
| silver | Cleaned and standardized datasets |
| gold | Business-ready analytical tables |
| ops | Audit and operational metadata |

This organization makes the platform easier to govern and maintain.

# 6. Explicit PySpark Schemas

One of the most important implementation decisions was defining explicit schemas for the source datasets.

Example:

```python
from pyspark.sql import types as T

products_schema = T.StructType([
    T.StructField("product_id", T.StringType(), True),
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

The actual schema definitions in the notebook were provided for all ten datasets.

## 6.1 What is StructType?

`StructType` defines the schema of a Spark DataFrame.

It contains a collection of `StructField` definitions.

Each `StructField` defines:

- Column name.
- Data type.
- Nullability.
- Optional metadata.

For example:

```python
T.StructField(
    "product_id",
    T.StringType(),
    True
)
```

This defines a nullable string column called `product_id`.

## 6.2 Why use explicit schemas?

Spark can infer schemas from CSV files.

However, schema inference introduces uncertainty.

For example, if a numeric column contains:

```text
100
200
300
UNKNOWN
```

Spark may infer an unexpected type or require additional inference work.

Explicit schemas provide predictable ingestion behaviour.

Advantages:

1. Consistent column types.
2. Reduced dependence on inference.
3. Better control over schema changes.
4. Easier validation.
5. More predictable downstream processing.

### Why not use inferSchema?

Schema inference can require an additional scan of source data and may produce inconsistent results when source files contain mixed values.

For production ingestion, explicitly defining the expected source contract is generally preferable.

## 6.3 Why use StringType for some source fields?

The Bronze schema should reflect the source contract carefully.

Some date and timestamp fields were initially represented as strings.

This preserves the incoming representation and avoids prematurely imposing business conversion rules.

Silver can subsequently parse and standardize dates and timestamps with explicit error handling.

Similarly, identifiers such as product IDs and supplier IDs are often represented as strings even when they contain only digits.

An identifier is not necessarily a numeric measure.

# 7. Reading Files with PySpark

We used Spark's CSV reader to load the landing files.

General pattern:

```python
df = (
    spark.read
    .format("csv")
    .option("header", True)
    .schema(products_schema)
    .load(source_path)
)
```

### Understanding each component

| Component | Purpose |
|---|---|
| `spark.read` | Creates a DataFrame reader |
| `format("csv")` | Identifies the source format |
| `header=True` | Uses the first row as column names |
| `schema(...)` | Applies the explicitly defined schema |
| `load(...)` | Reads the specified source path |

### Why use a DataFrame?

A DataFrame provides a distributed, structured representation of source data.

It allows us to perform operations such as:

- Filtering.
- Selecting columns.
- Aggregation.
- Joining.
- Validation.
- Writing to Delta.

Spark DataFrames are lazily evaluated.

Defining a read or transformation does not necessarily execute the underlying computation immediately. Actions such as `count()`, `show()` and writes trigger execution.

# 8. Recursive File Discovery

Our landing directories contained individual dataset folders and manifest files.

We needed to identify the correct CSV files for ingestion.

We used recursive file discovery rather than assuming every file was directly under the root directory.

### Why recursive discovery?

In enterprise landing zones, data can be organized into nested directories.

A direct directory listing may not identify all files.

Recursive discovery allows us to locate files at different folder depths.

### Why validate file count?

For this initial snapshot, we expected exactly one CSV file for each dataset.

We checked that expectation before ingestion.

This prevented accidentally reading:

- Multiple historical runs.
- Unexpected duplicate files.
- Manifest files as data.
- Incomplete landing directories.

The initial run contained exactly ten expected CSV datasets.

# 9. Source File Metadata

We wanted to know which landing file produced each Bronze record.

Initially, we tried using:

```python
input_file_name()
```

However, we encountered an issue with this function in our Unity Catalog environment.

The solution was to use the file metadata column:

```python
from pyspark.sql import functions as F

df = df.withColumn(
    "_source_file",
    F.col("_metadata.file_path")
)
```

### What is `_metadata`?

Databricks exposes file metadata for supported file-based reads.

The `_metadata.file_path` field identifies the source file path.

### Why retain source file information?

Suppose a particular product record has an incorrect supplier ID.

Without source lineage, investigating the original input file becomes more difficult.

With source metadata, we can trace the record back to the landing file.

This is useful for:

- Debugging.
- Source reconciliation.
- Data lineage.
- Audit investigations.
- Reprocessing.

Important: `_metadata` is a special metadata column, not an ordinary business column physically present in the source CSV.

# 10. Bronze Ingestion Logic

We implemented ingestion for all ten datasets.

The notebook used the source schemas, file paths and target table names to load the data into Bronze.

Conceptually:

```python
for dataset_name in dataset_names:

    source_df = (
        spark.read
        .format("csv")
        .option("header", True)
        .schema(dataset_schema)
        .load(source_path)
    )

    bronze_df = source_df.withColumn(
        "_source_file",
        F.col("_metadata.file_path")
    )

    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )
```

This is a simplified representation of the ingestion pattern; use the actual notebook implementation as the executable source of truth.

## 10.1 Why Delta Lake?

We chose Delta Lake instead of storing the Bronze tables as plain Parquet directories.

Delta Lake provides:

- ACID transactions.
- Transaction history.
- Schema enforcement.
- Schema evolution capabilities.
- Time travel.
- Reliable concurrent reads and writes.

Parquet stores the data files. Delta adds a transaction log that manages table versions and committed changes.

### Delta table creation

Our target table naming pattern was:

```text
pharmaflow_dev.bronze.products
pharmaflow_dev.bronze.suppliers
pharmaflow_dev.bronze.stores
pharmaflow_dev.bronze.warehouses
pharmaflow_dev.bronze.inventory
pharmaflow_dev.bronze.sales
pharmaflow_dev.bronze.purchase_orders
pharmaflow_dev.bronze.purchase_order_lines
pharmaflow_dev.bronze.goods_receipts
pharmaflow_dev.bronze.product_price_history
```

### Why use a three-level table name?

```text
catalog.schema.table
```

For example:

```sql
SELECT *
FROM pharmaflow_dev.bronze.products;
```

The three-level namespace makes table ownership and organization explicit.

# 11. Why Did We Use Overwrite?

For our first ingestion, we used overwrite mode to establish the initial Bronze snapshot.

```python
df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(target_table)
```

### Why overwrite for the initial load?

The initial objective was to create a reproducible baseline from the Day 2 landing snapshot.

Overwrite makes it straightforward to rebuild the initial target during development.

### Is overwrite always appropriate in production?

No.

Repeatedly overwriting a Bronze table can remove previously ingested data.

Production designs generally consider:

- Append-only ingestion.
- Incremental processing.
- Batch IDs.
- Idempotent writes.
- MERGE operations.
- Controlled partition replacement.

For our later incremental ingestion stages, we will implement a more robust run-aware strategy.

**Important distinction:** Our Day 3 work was an initial snapshot ingestion, not an incremental streaming pipeline.

# 12. Operational Audit Logging

We created an audit table:

`pharmaflow_dev.ops.bronze_ingestion_audit`

The audit table records the ingestion activity.

It provides an operational record separate from the actual business data.

### Why create an audit table?

Imagine the sales Bronze table contains fewer records than expected.

An engineer should be able to investigate:

- Which dataset was processed?
- Which run executed?
- How many records were ingested?
- Did the process complete?
- When did the ingestion happen?

Audit logging supports operational observability.

### Why keep audit information in the ops schema?

Operational information should not be mixed with business records.

The `ops` schema provides a separate location for:

- Ingestion audit.
- Pipeline run information.
- Failure records.
- Execution metrics.
- Operational control tables.

### Actual Day 3 audit result

The notebook reported:

```text
Audit records written: 10
```

This corresponds to the ten datasets ingested during the run.

# 13. Reconciliation and Validation

After ingestion, we validated the Bronze results.

The most important check was comparing expected source counts with Bronze counts.

Expected:

```text
Master datasets       = 10,610
Transactional datasets = 485,000
--------------------------------
Total                 = 495,610
```

Expected Bronze result:

```text
Total records = 495,610
Failed datasets = 0
```

The reconciliation reported zero failed datasets.

### Why reconciliation matters

A successful Spark write does not automatically prove that the correct number of records reached the target.

For example:

| Source count | Bronze count | Status |
|---:|---:|---|
| 10,000 | 10,000 | PASS |
| 10,000 | 9,950 | FAIL |
| 10,000 | 10,050 | FAIL |

Count reconciliation is an important first-level validation.

However, equal counts do not guarantee identical data.

Production validation should also include:

- Primary-key checks.
- Duplicate detection.
- Null checks.
- Schema validation.
- Referential integrity.
- Business-rule validation.
- Optional checksum or aggregate comparisons.

# 14. Troubleshooting: input_file_name() Error

One of the practical issues we encountered was the use of:

```python
input_file_name()
```

The function was not supported in our Unity Catalog execution context.

We replaced it with:

```python
F.col("_metadata.file_path")
```

### Why did this matter?

The objective was to retain the original source file path as lineage metadata.

The problem was not the ingestion architecture itself; it was the method used to obtain source file information.

### Engineering lesson

When a Spark function is unavailable or unsupported in a particular runtime or governance context:

1. Read the actual error.
2. Identify the required capability.
3. Find a supported equivalent.
4. Test the replacement on a small dataset.
5. Validate the output before applying it across all datasets.

Do not change the overall architecture simply because one metadata function behaves differently.

# 15. Bronze vs Silver — Important Design Boundary

One of the most important architectural decisions is knowing what should and should not happen in Bronze.

| Operation | Bronze | Silver |
|---|---|---|
| Read source data | Yes | No, reads Bronze |
| Add source metadata | Yes | Can preserve |
| Retain source context | Yes | Yes, where useful |
| Standardize business values | No | Yes |
| Deduplicate records | No | Yes |
| Apply business rules | No | Yes |
| Validate business keys | Basic technical checks | Yes |
| Quarantine invalid business records | Usually downstream | Yes |
| Resolve conflicting records | No | Yes |

### Why preserve raw data?

Suppose we discover a bug in our Silver transformation logic.

If Bronze preserves the original source information, we can rerun Silver using the corrected transformation.

This avoids having to request the source data again.

Bronze therefore acts as a recoverable source of truth for downstream processing, subject to the project's retention and governance policies.

# 16. Production Engineering Improvements

Our Day 3 implementation established the initial Bronze layer. It is not yet a complete production ingestion framework.

The following improvements are important for enterprise workloads:

| Area | Future improvement |
|---|---|
| Ingestion mode | Incremental or append-only processing |
| File discovery | Auto Loader for continuously arriving files |
| Schema evolution | Explicit evolution and rescued-data strategy |
| Idempotency | Run-aware writes and duplicate prevention |
| Reliability | Retry and recovery mechanisms |
| Data quality | Technical validation and quarantine |
| Observability | Detailed per-table run metrics |
| Performance | Small-file management and compaction |
| Governance | Catalog/schema/table grants |
| Automation | ADF and Databricks Jobs orchestration |

### Auto Loader

For future file-based ingestion, Auto Loader can incrementally discover and process new files.

It provides:

- File discovery and tracking.
- Schema inference and evolution.
- Rescued data handling.
- Checkpoint-based recovery.

We will explore it in the dedicated streaming and Auto Loader phases of PharmaFlow.

### Why not use Auto Loader immediately?

Our Day 3 requirement was a controlled initial snapshot from a known set of files.

A batch read was simpler and sufficient for that objective.

We should introduce streaming and incremental file discovery when the source-arrival pattern requires it.

# 17. Day 3 Failure and Validation Evidence

Our Day 3 work included a deliberate missing-table failure test.

We ran:

```sql
SELECT *
FROM pharmaflow_dev.bronze.non_existing_table;
```

The query returned:

```text
[TABLE_OR_VIEW_NOT_FOUND]
SQLSTATE: 42P01
```

### Why perform a failure drill?

A production data engineer must understand how failures appear and how to diagnose them.

This test demonstrated that the catalog and schema resolution process correctly reports a missing table.

We also recorded the failure drill in:

`pharmaflow_dev.ops.failure_drill_log`

This demonstrates the separation between data ingestion and operational failure evidence.

# 18. Important Spark Concepts Learned

## 18.1 Lazy evaluation

Spark transformations are evaluated lazily.

For example:

```python
df = spark.read.csv(path)
filtered_df = df.filter(F.col("product_id").isNotNull())
```

The transformation plan is built but does not necessarily execute immediately.

An action such as:

```python
filtered_df.count()
```

triggers execution.

Why does Spark use lazy evaluation?

It allows the Catalyst optimizer to optimize the logical execution plan before processing the data.

## 18.2 DataFrame schema

A schema describes the structure of a DataFrame.

It defines column names, types and nullability.

It is important for predictable ingestion and downstream processing.

## 18.3 Delta transaction log

Delta Lake maintains a transaction log in `_delta_log`.

It tracks committed table changes and allows readers to identify consistent table versions.

This is a major difference between plain Parquet storage and Delta tables.

## 18.4 ACID transactions

Delta provides transactional guarantees for table operations.

The ACID properties are:

- Atomicity.
- Consistency.
- Isolation.
- Durability.

These properties are important when multiple jobs read or write analytical data.

# 19. Troubleshooting Reference

| Problem | Investigation |
|---|---|
| File not found | Check container, path and run ID |
| No CSV files found | Check recursive file discovery |
| Schema mismatch | Compare source structure and explicit schema |
| Unsupported file metadata function | Use supported `_metadata.file_path` |
| Table not found | Verify catalog, schema and table name |
| Permission denied | Check Unity Catalog grants and external-location access |
| Count mismatch | Reconcile source files and target table |
| Duplicate records | Investigate ingestion mode and run strategy |
| Too many small files | Inspect output partitions and consider compaction |

# 20. Day 3 Completion Summary

Completed activities:

- Verified master and transactional landing paths.
- Validated the expected source CSV files.
- Inspected manifest files.
- Defined explicit schemas for all ten datasets.
- Read source CSV files using PySpark.
- Captured source file metadata using `_metadata.file_path`.
- Created Bronze Delta tables in Unity Catalog.
- Created the Bronze ingestion audit table.
- Wrote ten audit records.
- Validated total record counts.
- Reconciled 495,610 source records.
- Confirmed zero failed datasets.
- Executed a deliberate missing-table failure drill.
- Recorded the failure in the operational failure log.

## Run Information

| Property | Value |
|---|---|
| Master run ID | `20261204T233738_941a04ac` |
| Transactional run ID | `20261205T000255_6257457e` |
| Source datasets | 10 |
| Master records | 10,610 |
| Transactional records | 485,000 |
| Total records | 495,610 |
| Audit records | 10 |
| Failed datasets | 0 |
| Catalog | `pharmaflow_dev` |
| Target schema | `bronze` |
| Audit schema | `ops` |

# 21. Interview Questions

**Q1. What is the Bronze layer?**

Bronze is the first layer of a medallion architecture. It stores ingested source data with source context and minimal transformation, providing traceability and replayability.

**Q2. Why do we use explicit schemas in PySpark?**

Explicit schemas provide predictable data types, reduce reliance on schema inference, and help detect unexpected source changes.

**Q3. What is the difference between Parquet and Delta?**

Parquet is a columnar file format. Delta Lake builds on Parquet by adding a transaction log and transactional capabilities such as ACID operations and time travel.

**Q4. Why did you use `_metadata.file_path`?**

It identifies the source file for records read from supported file sources. We used it to maintain source lineage in Bronze.

**Q5. Why do we add ingestion metadata?**

It allows engineers to trace records to a source, ingestion timestamp and execution run, making troubleshooting and audit investigations easier.

**Q6. Why not clean data in Bronze?**

Bronze should preserve source context. Cleaning and business standardization belong in Silver so that downstream logic can be corrected and replayed without losing the original input.

**Q7. What is the purpose of an audit table?**

An audit table maintains operational evidence of pipeline execution, such as datasets processed, row counts, run identifiers and execution status.

**Q8. Does matching record counts prove successful reconciliation?**

No. Count comparison is only a basic validation. Record-level and business-key checks are required for stronger correctness guarantees.

**Q9. Why did you use overwrite for the initial ingestion?**

It allowed us to establish a reproducible initial snapshot. Production ingestion generally needs append, incremental or idempotent write strategies depending on the source.

**Q10. How would you make this pipeline incremental?**

I would introduce file tracking through Auto Loader or an equivalent ingestion mechanism, maintain run metadata and use idempotent writes to prevent duplicates.

**Q11. What happens if a Silver transformation has a bug?**

We can correct the transformation and reprocess the required data from Bronze, provided the original data is retained.

**Q12. Why separate the Bronze and Ops schemas?**

Bronze contains ingested business datasets, while Ops contains operational information such as audits and failure records. This separation improves governance and maintainability.

---

# 22. Final Engineering Takeaway

Day 3 established the first persistent analytical layer of PharmaFlow.

The key achievement was not merely reading CSV files and saving Delta tables.

We established a repeatable ingestion foundation with:

1. Explicit source schemas.
2. Controlled file discovery.
3. Source lineage metadata.
4. Unity Catalog table organization.
5. Delta Lake storage.
6. Operational audit logging.
7. Source-to-target reconciliation.
8. Failure testing.

This makes the Bronze layer a reliable foundation for subsequent Silver transformations and Gold analytical models.

**Day 3 completed — ADLS Gen2 Landing to Unity Catalog Bronze.**