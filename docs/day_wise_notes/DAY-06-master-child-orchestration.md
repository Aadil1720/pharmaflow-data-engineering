# Day 6 — Master/Child Pipeline Orchestration

## 1. Objective

Implement enterprise-style orchestration in Azure Data Factory using master and child pipelines.

The objective was to move from a single metadata-driven pipeline to a reusable orchestration architecture supporting:

- Sequential and parallel execution.
- Parent-child pipeline communication.
- Dynamic parameter passing.
- Execution tracking through Run IDs.
- Failure propagation.
- Centralized operational audit logging.
- Controlled failure testing.

## 2. Architecture

```text
Azure SQL Database
       |
       v
PL_Master_Ingestion_Orchestrator
       |
       v
Lookup_Active_Config
       |
       v
ForEach_Child_Pipeline
       |
       v
Execute_Child_SQL_Ingestion
       |
       v
PL_Child_SQL_Table_Ingestion
       |
       v
Copy_SQL_To_ADLS
       |
       +--------------------+
       |                    |
    Success                Failure
       |                    |
       v                    v
 SP_Log_Success       SP_Log_Failure
       |                    |
       v                    v
 Azure SQL Audit      Fail_Child_Pipeline
                            |
                            v
                     Parent Failure
```

## 3. Child Pipeline

Pipeline: `PL_Child_SQL_Table_Ingestion`

### Parameters

| Parameter | Type |
|---|---|
| p_config_id | Int |
| p_source_schema | String |
| p_source_table | String |
| p_sink_container | String |
| p_sink_folder | String |
| p_parent_run_id | String |

### Copy activity

Activity: `Copy_SQL_To_ADLS`

Source dataset: `DS_AzureSql_SourceTable`

Sink dataset: `DS_ADLS_Parquet_Sink`

Dynamic source parameters:

```text
p_schema:
@pipeline().parameters.p_source_schema

p_table:
@pipeline().parameters.p_source_table
```

Dynamic sink directory:

```text
@concat(
    pipeline().parameters.p_sink_folder,
    '/ingestion_date=',
    formatDateTime(utcNow(),'yyyy-MM-dd'),
    '/run_id=',
    pipeline().parameters.p_parent_run_id
)
```

File name:

```text
@concat(pipeline().parameters.p_source_table, '.parquet')
```

## 4. Master Pipeline

Pipeline: `PL_Master_Ingestion_Orchestrator`

Activities:

1. Lookup_Active_Config
2. ForEach_Child_Pipeline
3. Execute_Child_SQL_Ingestion

Lookup configuration:

- First row only: False.
- Retrieves all active configurations.

ForEach Items:

```text
@activity('Lookup_Active_Config').output.value
```

### Child pipeline parameter mapping

| Child parameter | Parent expression |
|---|---|
| p_config_id | `@item().config_id` |
| p_source_schema | `@item().source_schema` |
| p_source_table | `@item().source_table` |
| p_sink_container | `@item().sink_container` |
| p_sink_folder | `@item().sink_folder` |
| p_parent_run_id | `@pipeline().RunId` |

Execute Pipeline configuration:

- Wait on completion: True.
- Sequential mode: Tested.
- Parallel mode: Tested with Sequential=False and Batch count=2.

## 5. Sequential vs Parallel Execution

Both execution strategies were tested.

### Sequential execution

```text
Sequential = True
```

Each child executes after the previous child completes.

### Parallel execution

```text
Sequential = False
Batch count = 2
```

ADF allows up to two concurrent ForEach iterations.

Observed parallel and sequential test durations:

| Execution mode | Parent duration |
|---|---:|
| Parallel | 1 minute 6 seconds |
| Sequential | 2 minutes |

Observed reduction: 54 seconds (45%).

These are results from the specific test runs, not guaranteed performance improvements for every workload.

### Production considerations

- Parallel execution improves throughput when workloads are independent.
- Batch count controls maximum iteration concurrency.
- More concurrency can increase source database load and integration runtime pressure.
- Sequential execution is appropriate when dependencies or ordering requirements exist.
- Actual concurrency is subject to service capacity and other limits.

## 6. Parent-Child Run ID Correlation

The parent Run ID is passed into the child as:

```text
@pipeline().RunId
```

The child accesses it through:

```text
@pipeline().parameters.p_parent_run_id
```

The child Run ID is captured using:

```text
@pipeline().RunId
```

This allows multiple child executions to be associated with one master execution.

## 7. Operational Audit Logging

Azure SQL database: `free-sql-db-adil`

Audit table:

```sql
dbo.pipeline_execution_audit
```

Stored procedure:

```sql
dbo.usp_log_pipeline_execution
```

The audit table records:

- Parent pipeline name and Run ID.
- Child pipeline name and Run ID.
- Configuration ID.
- Source schema and table.
- Execution status.
- Start and end timestamps.
- Error message.

### Success branch

```text
Copy_SQL_To_ADLS
       |
   Upon Success
       |
       v
SP_Log_Success
```

Status:

```text
SUCCEEDED
```

### Failure branch

```text
Copy_SQL_To_ADLS
       |
   Upon Failure
       |
       v
SP_Log_Failure
       |
   Upon Success
       |
       v
Fail_Child_Pipeline
```

Status:

```text
FAILED
```

The Fail activity explicitly propagates the failure to the child pipeline after the audit record is written.

### Important ADF parameter mappings

Parent Run ID:

```text
@pipeline().parameters.p_parent_run_id
```

Child Run ID:

```text
@pipeline().RunId
```

Configuration ID:

```text
@pipeline().parameters.p_config_id
```

Failure message:

```text
@activity('Copy_SQL_To_ADLS').error.message
```

Copy start time:

```text
@activity('Copy_SQL_To_ADLS').ExecutionStartTime
```

## 8. Controlled Failure Drill

A deliberate source-table error was introduced:

```sql
UPDATE dbo.ingestion_config
SET source_table = 'invalid_purchase_order_lines'
WHERE config_id = 4;
```

Expected SQL exception:

```text
Invalid object name
'dbo.invalid_purchase_order_lines'.
```

### Observed ADF activity results

| Activity | Result |
|---|---|
| Copy_SQL_To_ADLS | Failed |
| SP_Log_Failure | Succeeded |
| Fail_Child_Pipeline | Failed |
| Master pipeline | Failed |

Three other independent table loads succeeded.

### Root cause of the initial audit issue

The ADF parameter name contained an invisible trailing TAB character:

```text
execution_status\t
```

SQL Server expected:

```text
execution_status
```

The malformed parameter caused SQL error 201:

```text
Procedure or function expects parameter
'@execution_status', which was not supplied.
```

The parameter was deleted and recreated with the correct name in both stored procedure activities.

The `config_id` mapping was also corrected to Int64, corresponding to SQL INT.

## 9. Final Audit Verification

The audit table contained eight records after the successful and failure tests.

| Audit IDs | Source | Status |
|---|---|---|
| 1–4 | Four source tables | SUCCEEDED |
| 5 | customers | SUCCEEDED |
| 6 | suppliers | SUCCEEDED |
| 7 | purchase_orders | SUCCEEDED |
| 8 | invalid_purchase_order_lines | FAILED |

The failed record captured the actual SQL error:

```text
Invalid object name
'dbo.invalid_purchase_order_lines'.
```

The four configurations were subsequently restored to their original source table names.

## 10. Key Engineering Learnings

### Why separate master and child pipelines?

Reusability and separation of responsibilities.

The master handles orchestration, while the child handles one unit of ingestion.

### Why Wait on completion = True?

The parent needs the child execution result before determining its own completion status.

### Why use a Fail activity?

Logging an error successfully does not automatically mean the child pipeline should succeed.

The Fail activity explicitly preserves failure semantics.

### Why maintain parent and child Run IDs?

They provide traceability across orchestration layers and make incident investigation easier.

### Why distinguish transient and permanent failures?

Examples:

- Transient: temporary network issue, service throttling.
- Permanent: invalid table name, missing object, incorrect configuration.

Retries should generally target transient failures, not permanent configuration errors.

## 11. Production Improvements Still Planned

- Retry policies for transient failures.
- Fallback logging if the audit stored procedure itself fails.
- Alerts for failed parent pipelines.
- Execution duration and retry-count metrics.
- Better failure classification.
- Explicit handling of independent table failures.
- Monitoring dashboards and SLA tracking.

## 12. Day 6 Completion

Completed:

- Master-child orchestration.
- Sequential execution.
- Parallel execution.
- Dynamic parameter passing.
- Parent-child Run ID correlation.
- Controlled source failure.
- Failure propagation.
- Success audit logging.
- Failure audit logging.
- SQL audit verification.
- Control-table restoration.

**Day 6 status: COMPLETED**

Project: PharmaFlow — Azure Data Engineering Capstone.
