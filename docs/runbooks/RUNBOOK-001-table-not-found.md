# RUNBOOK-001: Table Not Found Error

## 1. Incident Information

- Incident ID: DRILL-001
- Project: PharmaFlow
- Environment: Development
- Failure category: Data availability
- Severity: Simulated incident

## 2. Error Scenario

A downstream Spark SQL query attempts to read a table that does not exist.

Example:

```sql
SELECT *
FROM pharmaflow_dev.bronze.non_existing_table;
```

## 3. Potential Root Causes

- Incorrect table name.
- Incorrect catalog or schema.
- Upstream ingestion has not completed.
- Table creation failed.
- Table was renamed or dropped.

## 4. Investigation Procedure

1. Capture the complete error message and error class.
2. Verify the active catalog.
3. Check whether the target schema exists.
4. Check whether the expected table exists.
5. Inspect the upstream pipeline execution status.
6. Confirm whether the table was renamed or intentionally removed.

## 5. Recovery Procedure

1. Correct the table reference if it is incorrect.
2. If the upstream ingestion failed, investigate and rerun it safely.
3. Verify the table exists before rerunning downstream processing.
4. Confirm the query returns the expected data.

## 6. Prevention

- Validate source and target objects before execution.
- Add pipeline dependency checks.
- Implement structured error logging.
- Add data availability checks before downstream processing.

## 7. Validation

The simulated failure was recorded in:

`pharmaflow_dev.ops.failure_drill_log`

The recovery process verifies catalog, schema and table availability before retrying.