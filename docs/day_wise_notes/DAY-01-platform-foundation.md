# PharmaFlow — Day 1: Azure Data Engineering Platform Foundation

**Project:** PharmaFlow
**Day:** 1 of 25
**Date:** 4 December 2026
**Environment:** Development
**Azure Region:** Central India
**GitHub:** [https://github.com/Aadil1720/pharmaflow-data-engineering](https://github.com/Aadil1720/pharmaflow-data-engineering)

---

# 1. Day 1 Objective

The objective of Day 1 was to establish the foundational cloud infrastructure required to build an enterprise-style Azure Data Engineering Lakehouse.

Before developing ingestion pipelines, we needed to establish:

1. Azure resource organization.
2. ADLS Gen2 storage.
3. Managed identity authentication.
4. Azure Databricks workspace.
5. Unity Catalog governance.
6. External storage locations.
7. Databricks compute.
8. GitHub version control.
9. Platform smoke testing.
10. Failure simulation and documentation.

**Key principle:** Infrastructure and access validation should happen before pipeline development.

# 2. Overall Architecture

The initial platform architecture:

Azure Subscription
|
+-- Resource Group
\|     |
\|     +-- Azure Data Lake Storage Gen2
\|     |
\|     +-- Azure Databricks Workspace
\|     |
\|     +-- Databricks Access Connector
|
+-- Azure Databricks
|
+-- Unity Catalog
\|     |
\|     +-- pharmaflow_dev
\|           |
\|           +-- bronze
\|           +-- silver
\|           +-- gold
\|           +-- ops
|
+-- Managed Identity
|
+-- PySpark / Delta Lake
|
+-- GitHub Integration

Future orchestration:
Azure Data Factory
|
+-- Ingestion pipelines
|
+-- Databricks transformations

# 3. Azure Resource Configuration

## 3.1 Resource Group

Resource group:

`rg-pharmaflow-dev-centralindia`

Region:

`centralindia`

Purpose:

A resource group logically organizes Azure resources belonging to the PharmaFlow development environment.

Benefits:

- Centralized resource management.
- Common lifecycle management.
- Easier cost monitoring.
- Consistent tagging.
- Simplified cleanup.

## 3.2 Resource Tags

Mandatory project tags:

| Key        | Value         |
| ---------- | ------------- |
| env        | dev           |
| workload   | pharmaflow    |
| owner      | project-owner |
| costcenter | learning-lab  |
| expires    | 2026-12-28    |

Why tags matter:

- Identify resource ownership.
- Track project costs.
- Separate development and production resources.
- Identify temporary resources.
- Support automated cleanup policies.

Important: Verify that every relevant resource, including the Databricks workspace, has the required tags.

# 4. Azure Data Lake Storage Gen2

Storage account:

`stpharmaflowdev276499`

Storage type:

- StorageV2
- Standard LRS
- Hierarchical Namespace enabled
- HTTPS-only access
- TLS 1.2
- Public blob access disabled

## 4.1 Containers Created

| Container   | Responsibility                      |
| ----------- | ----------------------------------- |
| landing     | Raw incoming source files           |
| bronze      | Raw ingested data                   |
| silver      | Cleansed and standardized data      |
| gold        | Business-ready datasets             |
| quarantine  | Invalid or rejected records         |
| checkpoints | Streaming and ingestion checkpoints |
| managed     | Unity Catalog managed storage       |

## 4.2 Medallion Architecture

### Landing Layer

Receives source data without applying business transformations.

Examples:

- CSV files
- JSON files
- Parquet files
- API responses

### Bronze Layer

Stores ingested source data with ingestion metadata.

Typical metadata:

- source_file
- ingestion_timestamp
- batch_id
- source_system

### Silver Layer

Contains cleansed, standardized and validated data.

Typical operations:

- Null handling
- Deduplication
- Type casting
- Data quality validation
- Standardization

### Gold Layer

Contains business-oriented datasets.

Examples:

- Sales summary
- Inventory analytics
- Product performance
- Pharmacy reporting

### Quarantine Layer

Stores records that fail validation or business rules.

### Checkpoints Layer

Stores streaming progress and state information. Checkpoints must not be casually deleted because they can affect recovery and processing guarantees.

# 5. Azure Databricks Access Connector and Managed Identity

Access Connector:

`dbac-pharmaflow-dev-001`

Authentication approach:

Azure Databricks uses a managed identity through the Access Connector to access ADLS Gen2.

## 5.1 What is a Managed Identity?

A managed identity is an identity managed by Microsoft Entra ID for an Azure resource.

It allows supported services to authenticate to other Azure services without embedding credentials in application code.

Without managed identity:

Application → Storage account key / secret → ADLS

With managed identity:

Databricks → Entra ID identity → Azure RBAC authorization → ADLS

Benefits:

- No hardcoded storage keys.
- Reduced credential management.
- Better security.
- Centralized access control.
- Easier credential rotation management.

## 5.2 Azure RBAC

The Storage Blob Data Contributor role was assigned to the required identities.

This role supports reading, writing and deleting blob data within its assigned scope.

Important distinction:

Azure subscription Owner does not automatically mean Databricks Account Admin.

Azure RBAC and Databricks Unity Catalog permissions are separate authorization systems.

# 6. Azure Databricks Workspace

Workspace:

`dbw-pharmaflow-dev`

Region:

Central India.

Workspace tier:

Premium.

Networking selection during creation:

- Hybrid configuration selected.
- Secure cluster connectivity enabled.
- No customer-managed VNet selected.

Important:

The workspace was deployed successfully, but deployment does not guarantee that every VM SKU will be available.

## 6.1 Azure Regional Capacity Issue

During compute configuration, Databricks displayed a warning:

- Existing cloud quotas reduced the default compute size.
- Central India had limited VM capacity.
- A quota increase might not resolve regional capacity constraints.

Lesson:

Quota availability and physical regional VM capacity are different constraints.

A VM SKU must satisfy both quota and regional availability requirements.

# 7. Unity Catalog

Unity Catalog provides centralized data governance in Databricks.

It manages:

- Catalogs
- Schemas
- Tables
- Views
- Volumes
- External locations
- Storage credentials
- Permissions

## 7.1 Catalog

Created catalog:

`pharmaflow_dev`

Managed storage root:

`abfss://managed@stpharmaflowdev276499.dfs.core.windows.net/pharmaflow_dev/`

Why a managed storage root?

Unity Catalog requires a storage location for managed objects when the metastore does not already provide a default storage root.

## 7.2 Schemas

Created schemas:

```sql
CREATE SCHEMA IF NOT EXISTS pharmaflow_dev.bronze;
CREATE SCHEMA IF NOT EXISTS pharmaflow_dev.silver;
CREATE SCHEMA IF NOT EXISTS pharmaflow_dev.gold;
CREATE SCHEMA IF NOT EXISTS pharmaflow_dev.ops;
```

Responsibilities:

| Schema | Purpose                               |
| ------ | ------------------------------------- |
| bronze | Raw ingested tables                   |
| silver | Cleansed tables                       |
| gold   | Business-ready tables                 |
| ops    | Operational metadata and audit tables |

## 7.3 Storage Credentials

Created a Unity Catalog storage credential using the explicit Azure Databricks Access Connector managed identity.

Credential:

`pharmaflow_adls_credential_azuremanagedidentity_1796358029206`

The core storage access validations succeeded.

File Events provisioning and teardown validations failed because additional Azure permissions were unavailable.

Decision:

Deferred File Events configuration. It is not required for our initial batch ingestion implementation.

## 7.4 External Locations

Created external locations:

| External Location          | ADLS Container |
| -------------------------- | -------------- |
| pharmaflow_landing_ext     | landing        |
| pharmaflow_bronze_ext      | bronze         |
| pharmaflow_silver_ext      | silver         |
| pharmaflow_gold_ext        | gold           |
| pharmaflow_quarantine_ext  | quarantine     |
| pharmaflow_checkpoints_ext | checkpoints    |
| pharmaflow_managed_ext     | managed        |

Example external location:

```text
abfss://landing@stpharmaflowdev276499.dfs.core.windows.net/
```

External location concept:

An external location is a Unity Catalog securable object that combines a cloud storage path with a storage credential.

It allows governed access to cloud storage.

Important distinction:

Storage credential = How Databricks authenticates.

External location = Which cloud storage path is governed.

Managed storage = Storage managed by Unity Catalog for managed objects.

These are related but different concepts.

# 8. Databricks Compute

Compute purpose:

Interactive development, notebook execution and debugging.

Selected compute type:

All-purpose compute.

Configuration targets:

| Setting          | Intended configuration                                |
| ---------------- | ----------------------------------------------------- |
| Cluster name     | pharmaflow-dev-all-purpose                            |
| Runtime          | 18 LTS                                                |
| Spark version    | 4.1.0                                                 |
| Runtime engine   | Standard (Photon disabled)                            |
| Single node      | Enabled                                               |
| Auto-termination | 10 minutes                                            |
| Node type        | Verify final selected SKU in cluster configuration    |
| Policy           | Verify final selected policy in cluster configuration |

Note: The exact final node type and policy should be copied from the deployed cluster configuration rather than inferred from the earlier selection screens.

## 8.1 All-purpose vs Job Compute

All-purpose compute:

- Interactive notebook development.
- Debugging.
- Exploratory analysis.
- Manual testing.

Job compute:

- Automated workloads.
- Scheduled pipelines.
- Databricks Workflows.
- Production-oriented execution.

Our Day 1 choice was All-purpose compute because we needed interactive development.

Future automated jobs will use job compute where supported.

## 8.2 Compute Startup Delays

The cluster took longer to start because Azure needed to provision compute resources and Databricks needed to initialize Spark.

Contributing factors can include:

- VM allocation.
- Regional capacity.
- Quota restrictions.
- Runtime initialization.

Optimization decisions:

- Prepare code before starting the cluster.
- Group related notebook exercises into one session.
- Avoid unnecessary restarts.
- Retain automatic termination to control costs.

# 9. Databricks and GitHub Integration

GitHub repository:

[https://github.com/Aadil1720/pharmaflow-data-engineering](https://github.com/Aadil1720/pharmaflow-data-engineering)

Branch:

`main`

GitHub account:

`Aadil1720`

## 9.1 Git Concepts

Repository:

A version-controlled project containing files and history.

Commit:

A saved snapshot of local repository changes.

Push:

Publishes local commits to the remote repository.

Pull:

Retrieves remote repository changes.

Git status:

Displays working-tree changes.

## 9.2 Important Commands

```bash
git status
```

Check current repository changes.

```bash
git add .
```

Stage changes.

```bash
git commit -m "commit message"
```

Create a local commit.

```bash
git push origin main
```

Publish local commits to GitHub.

```bash
git pull origin main
```

Retrieve remote changes.

## 9.3 Empty Directories

Git does not track empty directories.

To preserve empty directories, we created `.gitkeep` files.

Example:

```text
databricks/
    notebooks/
        bronze/
            .gitkeep
        silver/
            .gitkeep
        gold/
            .gitkeep
```

## 9.4 GitHub Authorization Issue

Initial Git push returned HTTP 403.

Root cause:

The Databricks GitHub App did not have access to the repository.

Resolution:

Installed/configured the Databricks GitHub App with access to the PharmaFlow repository.

After authorization, the push succeeded.

Lesson:

Linking a GitHub account and granting the Databricks GitHub App repository access are distinct steps.

## 9.5 Repository Structure

```text
pharmaflow-data-engineering/
│
├── README.md
├── LICENSE
├── .gitignore
│
├── docs/
│   ├── architecture/
│   ├── adr/
│   ├── runbooks/
│   └── data-dictionary/
│
├── databricks/
│   ├── notebooks/
│   │   ├── bronze/
│   │   ├── silver/
│   │   └── gold/
│   └── workflows/
│
├── infrastructure/
│   └── bicep/
│
├── adf/
│   ├── pipelines/
│   ├── datasets/
│   └── linked-services/
│
├── src/
│   ├── generators/
│   └── utilities/
│
├── tests/
└── config/
```

## 9.6 Day 1 Documentation

Architecture decision record:

`docs/adr/ADR-001-platform-architecture.md`

Failure runbook:

`docs/runbooks/RUNBOOK-001-table-not-found.md`

These documents capture architecture decisions and operational troubleshooting procedures.

# 10. Platform Smoke Testing

Before beginning pipeline development, we validated the platform.

## 10.1 Spark Validation

```python
print("Spark version:", spark.version)

spark.sql("""
SELECT
    current_timestamp() AS test_time,
    current_user() AS current_user,
    current_catalog() AS current_catalog,
    current_schema() AS current_schema
""").show(truncate=False)
```

Purpose:

- Verify Spark execution.
- Verify current identity.
- Verify catalog context.

## 10.2 Unity Catalog Validation

```sql
USE CATALOG pharmaflow_dev;

SHOW SCHEMAS IN pharmaflow_dev;
```

Expected schemas:

- bronze
- silver
- gold
- ops

## 10.3 Managed Delta Table Validation

```sql
CREATE OR REPLACE TABLE pharmaflow_dev.ops.day01_smoke_test
USING DELTA
AS
SELECT
    'PharmaFlow' AS project_name,
    'Day 1' AS validation_stage,
    current_timestamp() AS created_at;
```

Read:

```sql
SELECT *
FROM pharmaflow_dev.ops.day01_smoke_test;
```

Purpose:

Validate Unity Catalog table creation, managed storage and Delta read/write functionality.

## 10.4 ADLS Connectivity Validation

```python
landing_path = (
    "abfss://landing@stpharmaflowdev276499.dfs.core.windows.net/"
)

display(dbutils.fs.ls(landing_path))
```

Write and read test:

```python
test_path = landing_path + "_platform_smoke_test/day01_test.txt"

try:
    dbutils.fs.put(
        test_path,
        "PharmaFlow Day 1 ADLS connectivity test",
        overwrite=True
    )

    print(dbutils.fs.head(test_path))

finally:
    dbutils.fs.rm(
        landing_path + "_platform_smoke_test",
        recurse=True
    )
```

Result:

The user reported that Spark, Unity Catalog, managed Delta and ADLS tests passed.

# 11. Controlled Failure Drill

Objective:

Simulate a production-style missing-table failure.

Executed SQL:

```sql
SELECT *
FROM pharmaflow_dev.bronze.non_existing_table;
```

Actual error:

```text
[TABLE_OR_VIEW_NOT_FOUND]

The table or view
pharmaflow_dev.bronze.non_existing_table
cannot be found.

SQLSTATE: 42P01
```

## 11.1 Root Cause

The referenced table does not exist in the specified catalog and schema.

Possible real-world causes:

- Incorrect table name.
- Incorrect catalog.
- Incorrect schema.
- Upstream pipeline failed.
- Table was renamed or dropped.
- Dependency was executed before the upstream table was created.

## 11.2 Diagnostic Commands

```sql
SHOW CATALOGS;
```

```sql
SHOW SCHEMAS IN pharmaflow_dev;
```

```sql
SHOW TABLES IN pharmaflow_dev.bronze;
```

These commands help isolate the missing object.

## 11.3 Operational Audit Table

Created:

`pharmaflow_dev.ops.failure_drill_log`

```sql
CREATE TABLE IF NOT EXISTS pharmaflow_dev.ops.failure_drill_log
(
    drill_id STRING,
    failure_type STRING,
    failed_object STRING,
    root_cause STRING,
    resolution STRING,
    execution_time TIMESTAMP
)
USING DELTA;
```

Insert incident:

```sql
INSERT INTO pharmaflow_dev.ops.failure_drill_log
VALUES (
    'DRILL-001',
    'TABLE_NOT_FOUND',
    'pharmaflow_dev.bronze.non_existing_table',
    'Referenced table does not exist',
    'Verified catalog, schema and table availability',
    current_timestamp()
);
```

Verify:

```sql
SELECT *
FROM pharmaflow_dev.ops.failure_drill_log;
```

## 11.4 Production Recovery Approach

A production pipeline should not blindly create a missing table to hide an error.

Recommended investigation:

1. Capture the complete error and error class.
2. Verify catalog and schema.
3. Check table existence.
4. Inspect upstream pipeline execution.
5. Confirm whether the source was renamed or removed.
6. Correct the dependency or rerun the failed upstream operation.
7. Validate before retrying downstream processing.

Runbook:

`docs/runbooks/RUNBOOK-001-table-not-found.md`

# 12. Cost and Resource Management

Development environment constraints:

- Azure Free Trial credit: $200.
- Subscription expiry: 28 December 2026.
- Compute quota: Four vCPUs.
- Single-node Databricks only.
- No ADF Mapping Data Flows.
- No always-on resources.
- Target daily spend: approximately $6–8.

Important cost controls:

1. Enable cluster auto-termination.
2. Stop unused resources.
3. Avoid repeated cluster creation.
4. Avoid unnecessary multi-node configurations.
5. Use Databricks for transformations instead of ADF Mapping Data Flows.
6. Record actual credit consumption after development sessions.

Actual Day 1 credit consumption must be recorded from Azure Cost Management; do not estimate it from cluster uptime alone.

# 13. Day 1 Lessons Learned

### Architecture

- Establish cloud infrastructure before building pipelines.
- Separate landing, bronze, silver and gold responsibilities.
- Understand managed versus external storage.
- Understand storage credentials versus external locations.

### Security

- Prefer managed identities over hardcoded credentials.
- Azure RBAC and Unity Catalog grants serve different purposes.
- GitHub account linking and GitHub App repository permissions are separate.

### Databricks

- All-purpose compute is useful for interactive development.
- Job compute is better suited to automated workloads.
- Regional VM capacity and subscription quota are separate constraints.
- Spark startup time is part of the development cost.

### Git

- Git tracks files, not empty folders.
- Commits are local until pushed.
- GitHub App access must include the target repository.
- Preserve local commits when troubleshooting authentication.

### Operations

- Capture error messages.
- Diagnose before attempting recovery.
- Record incidents and resolutions.
- Keep runbooks alongside project code.

# 14. Pending Day 1 Closure Items

Before Day 2:

- [x] Verify tags on all required Azure resources.
- [x] Verify final cluster node type, policy and runtime.
- [x] Complete README documentation.
- [x] Confirm ADR-001 is pushed to GitHub.
- [x] Confirm RUNBOOK-001 is pushed to GitHub.
- [x] Record actual Azure credit consumption.
- [x] Terminate the All-purpose cluster after all work is complete.

# 15. Day 2 Preview

Day 2 focuses on synthetic data generation and landing-zone design.

Planned work:

1. Define PharmaFlow source systems.
2. Design synthetic pharmacy product data.
3. Generate vendor inventory CSV files.
4. Generate sales transaction files.
5. Generate supplier reference data.
6. Introduce intentional bad records.
7. Create date-partitioned landing paths.
8. Validate file formats and schemas.
9. Document source-to-target metadata.
10. Commit generators and sample metadata to GitHub.

**Day 1 outcome:** The foundational Azure Data Engineering platform was deployed, validated and documented. The environment is ready for the next phase of development, subject to completion of the listed closure checks.
