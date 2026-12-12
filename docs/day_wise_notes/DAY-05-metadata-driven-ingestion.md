# Day 5 – Metadata-Driven Ingestion Framework using Azure Data Factory

## 1. Day 5 Overview

### Objective

Build a reusable, metadata-driven ingestion framework using Azure Data Factory (ADF), Azure SQL Database and Azure Data Lake Storage Gen2 (ADLS Gen2).

Instead of creating an individual Copy Activity or pipeline for every source table, we created a centralized SQL control table that stores ingestion configurations.

ADF reads the active configurations and dynamically processes each source table using:

**Lookup → ForEach → Copy Activity**

### Architecture

Azure SQL Database (`free-sql-db-adil`)
- Source tables
- `dbo.ingestion_config` control table

↓

Azure Data Factory (`adf-pharmaflow-dev-adil`)
- Managed Identity authentication
- Lookup Activity
- ForEach Activity
- Dynamic Copy Activity

↓

Azure Data Lake Storage Gen2 (`stpharmaflowdev276499`)
- Landing container
- Date-partitioned folders
- Run-specific Parquet files

### Day 5 deliverables

1. Created Azure Data Factory.
2. Enabled system-assigned managed identity.
3. Configured ADLS and Azure SQL permissions.
4. Created and published Linked Services.
5. Created SQL metadata control table.
6. Created parameterized datasets.
7. Implemented Lookup → ForEach → Copy.
8. Executed the pipeline successfully.
9. Verified Parquet data using Databricks.

---

## 2. Azure Data Factory Setup

### Resource configuration

| Property | Configuration |
|---|---|
| Factory name | `adf-pharmaflow-dev-adil` |
| Resource group | `rg-pharmaflow-dev-centralindia` |
| Region | Central India |
| Version | V2 |
| Integration Runtime | AutoResolveIntegrationRuntime |
| Authentication | System-assigned Managed Identity |

ADF is responsible for orchestration and data movement.

Databricks will handle complex transformations in subsequent pipeline stages.

### Why Azure Data Factory?

ADF provides:
- Pipeline orchestration.
- Source and destination connectivity.
- Copy Activity for data movement.
- Lookup for metadata retrieval.
- ForEach for dynamic processing.
- Scheduling, monitoring and retry capabilities.

We use ADF for ingestion and orchestration instead of ADF Mapping Data Flows because of our Azure subscription compute constraints.

---

## 3. Managed Identity and Security Configuration

### 3.1 System-assigned Managed Identity

Enabled the system-assigned managed identity for:

`adf-pharmaflow-dev-adil`

Object ID:

`eb2f3976-bab8-4d1f-a3e4-cff94b8a8c28`

Managed Identity allows ADF to authenticate with supported Azure services without storing passwords or storage keys in Linked Services.

### 3.2 ADLS Gen2 permissions

Assigned the following role:

| Property | Value |
|---|---|
| Role | Storage Blob Data Contributor |
| Identity | ADF managed identity |
| Scope | `landing` container |

This permission allows ADF to read, write and delete data within the assigned container.

We deliberately used container-level access instead of granting access to the entire storage account.

### 3.3 Azure SQL permissions

Created a contained database user for ADF:

```sql
CREATE USER [adf-pharmaflow-dev-adil]
FROM EXTERNAL PROVIDER;

GRANT CONNECT TO [adf-pharmaflow-dev-adil];
```

Granted SELECT permissions:

```sql
GRANT SELECT ON OBJECT::dbo.customers
TO [adf-pharmaflow-dev-adil];

GRANT SELECT ON OBJECT::dbo.suppliers
TO [adf-pharmaflow-dev-adil];

GRANT SELECT ON OBJECT::dbo.purchase_orders
TO [adf-pharmaflow-dev-adil];

GRANT SELECT ON OBJECT::dbo.purchase_order_lines
TO [adf-pharmaflow-dev-adil];
```

After creating the control table:

```sql
GRANT SELECT ON OBJECT::dbo.ingestion_config
TO [adf-pharmaflow-dev-adil];
```

### Authentication vs Authorization

**Authentication:** Verifies the identity attempting to access a resource.

**Authorization:** Determines what that identity is allowed to do.

In our implementation:
- Managed Identity provides authentication.
- Azure RBAC controls access to ADLS.
- SQL database permissions control access to Azure SQL tables.

We avoided assigning `db_owner` to the ADF identity.

---

## 4. ADF Linked Services

A Linked Service defines the connection information required to connect ADF to an external service.

We created two Linked Services.

### 4.1 Azure SQL Linked Service

| Property | Value |
|---|---|
| Name | `LS_AzureSql_PharmaFlow` |
| Connector | Azure SQL Database |
| Server | `sql-pharmaflow-dev-adil.database.windows.net` |
| Database | `free-sql-db-adil` |
| Authentication | System-assigned Managed Identity |
| Integration Runtime | AutoResolveIntegrationRuntime |

### 4.2 ADLS Gen2 Linked Service

| Property | Value |
|---|---|
| Name | `LS_ADLS_PharmaFlow` |
| Connector | Azure Data Lake Storage Gen2 |
| URL | `https://stpharmaflowdev276499.dfs.core.windows.net` |
| Authentication | System-assigned Managed Identity |
| Integration Runtime | AutoResolveIntegrationRuntime |

Important: The Linked Service URL identifies the storage account, not the container.

The container name `landing` is specified in the dataset.

### Linked Service troubleshooting

Initially, the ADLS Linked Service test returned:

`403 – AuthorizationPermissionMismatch`

The error referenced a container named `testconnection`, while the ADF identity had been granted access to `landing`.

We changed the test connection option to **To file path**, specified the `landing` filesystem and successfully proceeded.

The first connection attempts failed, but the final pipeline execution succeeded.

### Save vs Publish

- Save: Stores changes in the authoring environment.
- Publish: Deploys the changes to the live Data Factory.
- Test connection: Checks whether the configured connection can be established.

---

## 5. SQL Metadata Control Table

### Why do we need a control table?

Without metadata-driven ingestion, we would need separate hardcoded configurations for each source table.

This approach becomes difficult to maintain when the number of source tables increases.

A control table stores ingestion configuration centrally.

ADF reads this metadata and uses it to decide:
- Which tables to ingest.
- Which schema to read.
- Where to write the data.
- Which file format to use.
- Whether the table is active.
- Whether the configured load type is full or incremental.

### Table creation

Database: `free-sql-db-adil`

Schema: `dbo`

Table: `ingestion_config`

```sql
CREATE TABLE dbo.ingestion_config
(
    config_id INT IDENTITY(1,1) PRIMARY KEY,

    source_schema VARCHAR(100) NOT NULL,
    source_table VARCHAR(200) NOT NULL,

    sink_container VARCHAR(100) NOT NULL,
    sink_folder VARCHAR(500) NOT NULL,

    file_format VARCHAR(20) NOT NULL DEFAULT 'PARQUET',
    load_type VARCHAR(20) NOT NULL DEFAULT 'FULL',

    is_active BIT NOT NULL DEFAULT 1,

    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),

    CONSTRAINT UQ_ingestion_config
        UNIQUE (source_schema, source_table),

    CONSTRAINT CK_ingestion_config_format
        CHECK (file_format IN ('PARQUET', 'CSV')),

    CONSTRAINT CK_ingestion_config_load_type
        CHECK (load_type IN ('FULL', 'INCREMENTAL'))
);
```

### Column explanations

| Column | Description |
|---|---|
| config_id | Unique configuration identifier |
| source_schema | Source database schema |
| source_table | Source table name |
| sink_container | Destination ADLS container |
| sink_folder | Destination folder |
| file_format | Output format |
| load_type | Full or incremental load |
| is_active | Controls whether the table is processed |
| created_at | Configuration creation timestamp |

### Insert configurations

```sql
INSERT INTO dbo.ingestion_config
(
    source_schema,
    source_table,
    sink_container,
    sink_folder,
    file_format,
    load_type,
    is_active
)
VALUES
('dbo', 'customers', 'landing',
 'azure_sql/customers', 'PARQUET', 'FULL', 1),

('dbo', 'suppliers', 'landing',
 'azure_sql/suppliers', 'PARQUET', 'FULL', 1),

('dbo', 'purchase_orders', 'landing',
 'azure_sql/purchase_orders', 'PARQUET', 'FULL', 1),

('dbo', 'purchase_order_lines', 'landing',
 'azure_sql/purchase_order_lines', 'PARQUET', 'FULL', 1);
```

### Verify configurations

```sql
SELECT *
FROM dbo.ingestion_config
ORDER BY config_id;
```

Expected: Four active configurations.

---

## 6. ADF Datasets

A Dataset represents the structure and location of the data used by an ADF activity.

We created three datasets.

| Dataset | Purpose |
|---|---|
| `DS_AzureSql_IngestionConfig` | Reads the SQL metadata control table |
| `DS_AzureSql_SourceTable` | Dynamically identifies the SQL source table |
| `DS_ADLS_Parquet_Sink` | Dynamically identifies the ADLS destination |

### 6.1 Metadata dataset

Linked Service: `LS_AzureSql_PharmaFlow`

Table:

`dbo.ingestion_config`

### 6.2 Parameterized SQL source dataset

Dataset parameters:

| Parameter | Type |
|---|---|
| p_schema | String |
| p_table | String |

Dynamic table properties:

```text
Schema: @dataset().p_schema
Table:  @dataset().p_table
```

The same dataset can now reference different SQL tables.

Examples:

- dbo.customers
- dbo.suppliers
- dbo.purchase_orders
- dbo.purchase_order_lines

### 6.3 Parameterized ADLS sink dataset

Dataset parameters:

| Parameter | Type |
|---|---|
| p_container | String |
| p_directory | String |
| p_file_name | String |

Dynamic connection properties:

```text
File system: @dataset().p_container
Directory:   @dataset().p_directory
File:        @dataset().p_file_name
```

This makes the destination dynamic.

---

## 7. ADF Pipeline Implementation

Pipeline name:

`PL_Metadata_Driven_Ingestion`

Our pipeline contains three main components.

### 7.1 Lookup Activity

Activity name:

`Lookup_Active_Config`

Purpose:

Reads active ingestion configurations from SQL.

SQL query:

```sql
SELECT
    config_id,
    source_schema,
    source_table,
    sink_container,
    sink_folder,
    file_format,
    load_type
FROM dbo.ingestion_config
WHERE is_active = 1
ORDER BY config_id;
```

Important setting:

`First row only = False`

Reason: We need all configuration records, not just the first record.

Lookup output is available through:

```text
@activity('Lookup_Active_Config').output.value
```

### 7.2 ForEach Activity

Activity name:

`ForEach_Ingestion_Config`

Items expression:

```text
@activity('Lookup_Active_Config').output.value
```

Sequential:

`True`

Reason for choosing sequential processing:

- Controlled source database load.
- Easier debugging.
- Predictable execution.
- Lower concurrency during initial testing.

Later, we can experiment with parallel execution using batchCount.

### 7.3 Copy Activity

Activity name:

`Copy_SQL_To_ADLS`

The Copy Activity runs inside ForEach.

Source:

`DS_AzureSql_SourceTable`

Source dataset parameters:

```text
p_schema = @item().source_schema

p_table = @item().source_table
```

Sink:

`DS_ADLS_Parquet_Sink`

Sink dataset parameters:

```text
p_container = @item().sink_container

p_directory =
@concat(
    item().sink_folder,
    '/ingestion_date=',
    formatDateTime(utcNow(),'yyyy-MM-dd'),
    '/run_id=',
    pipeline().RunId
)

p_file_name =
@concat(item().source_table, '.parquet')
```

### Why use @item()?

`@item()` accesses the current object being processed by the ForEach activity.

For example:

During the first iteration, it accesses the customers configuration.

During another iteration, it accesses the suppliers configuration.

Therefore, the same Copy Activity can process different tables dynamically.

---

## 8. ADLS Gen2 Landing Structure

Our pipeline creates date- and run-specific destination folders.

Example:

```text
landing/
└── azure_sql/
    ├── customers/
    │   └── ingestion_date=2026-12-10/
    │       └── run_id=<pipeline-run-id>/
    │           └── customers.parquet
    │
    ├── suppliers/
    │   └── ingestion_date=2026-12-10/
    │       └── run_id=<pipeline-run-id>/
    │           └── suppliers.parquet
    │
    ├── purchase_orders/
    │   └── ingestion_date=2026-12-10/
    │       └── run_id=<pipeline-run-id>/
    │           └── purchase_orders.parquet
    │
    └── purchase_order_lines/
        └── ingestion_date=2026-12-10/
            └── run_id=<pipeline-run-id>/
                └── purchase_order_lines.parquet
```

### Why use date partitioning?

Date partitioning helps:
- Organize ingestion data.
- Find data from a particular date.
- Support historical snapshots.
- Simplify debugging and backfills.

### Why use Run ID?

Each pipeline execution receives a unique Run ID.

This supports:
- Execution traceability.
- Run-level data identification.
- Historical comparisons.
- Troubleshooting.

A unique run folder does not automatically provide idempotency. We will design proper idempotent processing later.

---

## 9. Pipeline Execution and Monitoring

We published the pipeline and executed it using:

**Trigger Now**

Pipeline:

`PL_Metadata_Driven_Ingestion`

The Lookup activity succeeded, ForEach succeeded, and all four Copy executions succeeded.

### Copy Activity execution metrics

| Metric | Copy 1 | Copy 2 | Copy 3 | Copy 4 |
|---|---:|---:|---:|---:|
| Rows read | 5 | 5 | 5 | 5 |
| Rows copied | 5 | 5 | 5 | 5 |
| Files written | 1 | 1 | 1 | 1 |
| Data read (bytes) | 872 | 696 | 690 | 690 |
| Data written (bytes) | 2266 | 2011 | 2180 | 2180 |
| Copy duration | 13 sec | 14 sec | 14 sec | 14 sec |
| Errors | 0 | 0 | 0 | 0 |

### Other execution metrics

| Metric | Observed value |
|---|---|
| Integration Runtime | AutoResolveIntegrationRuntime |
| Region | Central India |
| Used DIUs per Copy | 4 |
| Parallel copies | 1 |
| Source peak connections | 1 |
| Sink peak connections | 1 |
| Data consistency verification | NotVerified |

### Understanding important metrics

**rowsRead:** Number of source rows read.

**rowsCopied:** Number of rows successfully copied.

**filesWritten:** Number of files created in the sink.

**dataRead:** Amount of source data read, in bytes.

**dataWritten:** Amount of destination data written, in bytes.

**usedDataIntegrationUnits:** Data Integration Units used by the Copy activity.

**usedParallelCopies:** Number of parallel copy operations used.

**NotVerified:** ADF's optional data consistency verification was not performed. This does not mean that the Copy Activity failed.

### Why can dataWritten be larger than dataRead?

Source and destination use different serialization formats.

Parquet has its own file structure and metadata. Therefore, source and destination byte counts do not have to match.

---

## 10. Databricks Data Verification

After successful ADF execution, we used Databricks to read the Parquet files from ADLS Gen2.

Example:

```python
STORAGE = "stpharmaflowdev276499"

path = (
    f"abfss://landing@{STORAGE}.dfs.core.windows.net/"
    "azure_sql/customers/"
)

df = spark.read.parquet(path)

display(df)
```

### Observed record counts

| Table | Databricks records |
|---|---:|
| customers | 5 |
| suppliers | 5 |
| purchase_orders | 5 |
| purchase_order_lines | 10 |

The user verified that the observed counts were correct for the data.

### Important reconciliation observation

ADF's supplied Copy Activity outputs reported five rows copied for each of the four executions.

Databricks reported ten records for `purchase_order_lines` under the inspected Run ID.

This difference was observed and accepted by the user as correct for the dataset. The precise reason for the difference was not established in the recorded execution results.

For production-grade reconciliation, always compare:
1. Source SQL count for the exact table and execution scope.
2. ADF Copy Activity rowsCopied for the corresponding iteration.
3. Destination Parquet count for the exact run folder.

Do not silently treat differing counts as a match.

---

## 11. Full Load vs Incremental Load

Our Day 5 implementation uses FULL load.

### Full Load

Extracts the complete configured source table.

Advantages:
- Simple implementation.
- Straightforward initial ingestion.
- Useful for small reference tables.

Disadvantages:
- Reprocesses existing records.
- Can consume more source and network resources.
- Can create repeated snapshots.

### Incremental Load

Extracts only new or changed records.

Common approaches:
- Watermark columns.
- Change Tracking.
- Change Data Capture (CDC).
- Modified timestamp.

Example watermark condition:

```sql
SELECT *
FROM dbo.customers
WHERE modified_at > @last_watermark;
```

A production incremental design must also handle:
- Late-arriving records.
- Updates and deletes.
- Duplicate delivery.
- Watermark advancement.
- Failure recovery.
- Idempotency.

We will develop incremental ingestion in a later project stage.

---

## 12. Production Improvements

Our Day 5 implementation is a working first version. The following are future enhancements:

| Area | Production enhancement |
|---|---|
| Metadata | Add validation and configuration versioning |
| Incremental loads | Watermark or CDC implementation |
| Audit | Store pipeline and activity execution results |
| Error handling | Capture errors per source table |
| Retries | Configure activity-specific retry policies |
| Idempotency | Prevent duplicate processing during reruns |
| Parallelism | Tune ForEach batchCount |
| Monitoring | Configure alerts and operational dashboards |
| Security | Review role scopes and least privilege |
| Data quality | Validate source-to-sink records and schema |

### Important design distinction

Metadata-driven ingestion is not automatically incremental ingestion.

The control table contains a `load_type` column, but the current pipeline does not yet implement separate incremental processing logic.

---

## 13. Troubleshooting and Lessons Learned

### Issue 1: ADLS Linked Service returned 403

Error:

`AuthorizationPermissionMismatch`

Cause investigated:
- ADF had access to the landing container.
- The initial connection test referenced a different container.

Resolution:
- Changed the connection test to `To file path`.
- Specified the `landing` filesystem.
- Proceeded with the configured Linked Service.

### Issue 2: Initial connection test failures

The first connection attempts failed, but subsequent tests and final pipeline execution succeeded.

Lesson:
A failed initial connection test should be recorded and investigated. A later successful execution proves connectivity for that execution, not that every transient issue has been permanently resolved.

### Issue 3: Source and destination count difference

ADF reported five rows copied for the purchase_order_lines iteration, while Databricks found ten records under the inspected Run ID.

Lesson:
Use the exact execution scope and compare source, activity and sink metrics before closing reconciliation.

---

## 14. Important Interview Questions and Answers

### Q1. What is metadata-driven ingestion?

Metadata-driven ingestion is an approach where source and destination configurations are stored externally, commonly in a control table.

The orchestration framework reads the metadata and dynamically executes ingestion activities.

This reduces hardcoding and improves maintainability.

### Q2. Why did you use Lookup Activity?

Lookup retrieves metadata from the SQL control table.

We used it to retrieve all active ingestion configurations and pass them to ForEach.

### Q3. Why was First Row Only disabled?

Because the control table contains multiple configurations.

We needed the entire result set through `output.value`.

### Q4. How does ForEach work?

ForEach iterates over an array of objects.

We passed the Lookup output array into ForEach and used `@item()` to access the current configuration.

### Q5. What is a parameterized dataset?

A parameterized dataset accepts values at runtime.

Instead of creating separate datasets for every source table, we created one reusable SQL dataset with schema and table parameters.

### Q6. Why use Managed Identity?

Managed Identity removes the need to store credentials in connection configurations.

It integrates with Microsoft Entra ID and Azure RBAC.

### Q7. What is the difference between Linked Service and Dataset?

Linked Service defines how to connect to a data store.

Dataset defines the specific data structure, table, file or location within that data store.

### Q8. Why did you use Parquet?

Parquet is a columnar storage format that is efficient for analytical workloads and integrates well with Spark and Databricks.

### Q9. Why did you choose sequential ForEach execution?

We started with sequential execution to control source database load and simplify troubleshooting.

Parallel execution can be introduced after evaluating source capacity and concurrency requirements.

### Q10. How would you implement incremental loading?

I would maintain a watermark for each source table, read records beyond the previous watermark, write them to the landing zone and update the watermark only after successful completion.

I would also design late-arrival handling, retries and idempotency.

### Q11. How would you handle a failure for one table?

I would capture the failed table's configuration ID, activity run ID and error details in an audit table.

I would design the pipeline so that individual table failures can be retried without unnecessarily reprocessing successful tables.

### Q12. Does metadata-driven ingestion mean we have eliminated all hardcoding?

No. The configuration is data-driven, but the orchestration logic and supported source/sink patterns still need to be designed and maintained.

---

## 15. Day 5 Final Summary

### What we built

A reusable metadata-driven ingestion framework using:

- Azure SQL Database.
- Azure Data Factory.
- System-assigned Managed Identity.
- Azure Data Lake Storage Gen2.
- Lookup Activity.
- ForEach Activity.
- Copy Activity.
- Parameterized datasets.
- Parquet output.
- Databricks validation.

### Architecture pattern

**Control Table → Lookup → ForEach → Dynamic Copy → ADLS Landing**

### Key learning

A scalable ingestion framework should separate metadata from orchestration logic.

Instead of maintaining many hardcoded pipelines, a centralized metadata table can drive a reusable ingestion workflow.

### Next: Day 6

**Master and Child Pipeline Orchestration**

Topics:
- Parent and child pipelines.
- Execute Pipeline activity.
- Sequential and parallel execution.
- ForEach concurrency.
- Retry and failure handling.
- Dependency management.
- Pipeline monitoring.

---

**Project:** PharmaFlow – Enterprise Data Engineering Platform  
**Day:** 05  
**Status:** Completed  
**Source systems:** Azure SQL Database  
**Orchestration:** Azure Data Factory  
**Landing:** Azure Data Lake Storage Gen2  
**Validation:** Azure Databricks / PySpark  
**Data:** Synthetic learning data