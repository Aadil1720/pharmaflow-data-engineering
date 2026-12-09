# Day 04 — Azure SQL Database Ingestion using Databricks JDBC

**Project:** PharmaFlow — Enterprise Data Engineering Platform  
**Day:** 04  
**Source:** Azure SQL Database  
**Processing Engine:** Azure Databricks / PySpark  
**Connectivity:** Microsoft SQL Server JDBC Driver  
**Authentication:** Microsoft Entra Service Principal  
**Destination:** Azure Data Lake Storage Gen2 (ADLS Gen2)  
**Storage Format:** Parquet  
**Status:** Completed

---

# 1. Objective

The objective of Day 4 was to establish secure connectivity between Azure SQL Database and Azure Databricks and implement a source-to-lake ingestion pipeline.

We implemented the following flow:

```text
Azure SQL Database
        |
        | JDBC Connection
        | Service Principal Authentication
        |
        v
Azure Databricks
        |
        | PySpark JDBC Reader
        | Source Validation
        | Ingestion Metadata
        |
        v
ADLS Gen2 - Landing Layer
        |
        | Parquet Files
        |
        v
Ready for Bronze Processing
```

The main learning objective was to understand how an enterprise data engineering platform extracts data from a relational database and lands it in a data lake.

# 2. Azure SQL Database Setup

## 2.1 SQL Server and database

We configured the following resources:

| Property | Configuration |
|---|---|
| SQL Server | sql-pharmaflow-dev-adil |
| Database | free-sql-db-adil |
| Server FQDN | sql-pharmaflow-dev-adil.database.windows.net |
| Port | 1433 |
| Authentication | Microsoft Entra ID |

**Why did we create Azure SQL Database?**

In enterprise environments, data does not always originate from files.

Business applications commonly store transactional data in relational databases such as:

- Azure SQL Database
- Microsoft SQL Server
- Azure Database for PostgreSQL
- Oracle
- MySQL

A data engineer must understand how to extract data from these systems without directly coupling the transformation layer to the operational database.

Azure SQL represents an operational relational source in our PharmaFlow architecture.

## 2.2 Important database naming issue

Initially, our JDBC connection string referenced:

`sqldb-pharmaflow-dev`

However, the actual database created in Azure was:

`free-sql-db-adil`

The connection was failing because the JDBC URL referenced the wrong database.

We verified the actual database using:

```sql
SELECT DB_NAME() AS current_database;
```

This returned:

```text
free-sql-db-adil
```

**Important lesson:** A SQL logical server can host multiple databases. The server name and database name are separate configuration values.

Always verify the target database before troubleshooting authentication.

# 3. Microsoft Entra Service Principal Authentication

## 3.1 Why did we use a Service Principal?

We need Databricks to authenticate to Azure SQL without storing a personal username and password in notebook code.

A Service Principal provides an application identity that can authenticate programmatically.

It is useful for:

- Automated data ingestion.
- Scheduled ETL pipelines.
- Application-to-application authentication.
- CI/CD deployments.
- Production workloads that should not depend on an individual employee account.

Our application:

`app-pharmaflow-sql-ingestion-dev`

We registered this application in Microsoft Entra ID.

## 3.2 Important application identifiers

An app registration provides several identifiers:

| Property | Meaning |
|---|---|
| Application (Client) ID | Identifies the application |
| Directory (Tenant) ID | Identifies the Entra tenant |
| Client Secret | Credential used by the application |

The Client ID and Tenant ID are identifiers, not passwords.

The Client Secret is sensitive and must never be committed to GitHub.

## 3.3 Databricks secret scope

We stored the credentials in an existing Databricks secret scope:

`pharmaflow-sql-scope`

Secret keys:

```text
sql-client-id
sql-tenant-id
sql-client-secret
```

We retrieve the credentials using:

```python
CLIENT_ID = dbutils.secrets.get(
    scope="pharmaflow-sql-scope",
    key="sql-client-id"
)

TENANT_ID = dbutils.secrets.get(
    scope="pharmaflow-sql-scope",
    key="sql-tenant-id"
)

CLIENT_SECRET = dbutils.secrets.get(
    scope="pharmaflow-sql-scope",
    key="sql-client-secret"
)
```

**Why use Databricks secrets?**

If credentials are hardcoded:

```python
CLIENT_SECRET = "my-secret-value"
```

they can accidentally become visible in notebook source code, Git history, logs, or shared workspace content.

Using a secret scope separates application credentials from application logic.

Production considerations:

- Use a governed secret-management solution.
- Rotate credentials.
- Restrict access to secrets.
- Prefer managed identities or federated credentials where supported.
- Never print credentials or access tokens.

# 4. Creating a Database User for the Application

Creating an Entra application does not automatically grant it access to an Azure SQL database.

We therefore created a database principal for the application.

The database user:

`app-pharmaflow-sql-ingestion-dev`

It was created using a SID-based external user definition.

The Client ID used for this application was:

`a59d45e1-4806-4765-b3b1-f430b3f66563`

The creation approach:

```sql
DECLARE @principal_name SYSNAME =
    'app-pharmaflow-sql-ingestion-dev';

DECLARE @clientId UNIQUEIDENTIFIER =
    'a59d45e1-4806-4765-b3b1-f430b3f66563';

DECLARE @sid_hex NVARCHAR(34) =
    CONVERT(
        VARCHAR(34),
        CONVERT(VARBINARY(16), @clientId),
        1
    );

DECLARE @cmd NVARCHAR(MAX) =
    N'CREATE USER [' + @principal_name +
    N'] WITH SID = ' + @sid_hex +
    N', TYPE = E;';

EXEC (@cmd);
```

**Why create a database user?**

Authentication and authorization are two different processes.

- Authentication establishes which identity is connecting.
- Authorization determines what that identity is allowed to do.

The service principal authenticates through Microsoft Entra ID. Azure SQL then needs a corresponding database principal to authorize its access.

## 4.1 Granting least-privilege access

We granted SELECT permission only on the required source tables:

```sql
GRANT SELECT ON OBJECT::dbo.customers
TO [app-pharmaflow-sql-ingestion-dev];

GRANT SELECT ON OBJECT::dbo.suppliers
TO [app-pharmaflow-sql-ingestion-dev];

GRANT SELECT ON OBJECT::dbo.purchase_orders
TO [app-pharmaflow-sql-ingestion-dev];

GRANT SELECT ON OBJECT::dbo.purchase_order_lines
TO [app-pharmaflow-sql-ingestion-dev];

GRANT CONNECT TO [app-pharmaflow-sql-ingestion-dev];
```

**Why table-level permissions?**

We do not want an ingestion application to receive unnecessary permissions such as:

- Database ownership.
- INSERT.
- UPDATE.
- DELETE.
- Schema modification.

The application only needs to read the source data.

This follows the principle of least privilege.

## 4.2 Verification

We verified the user using:

```sql
SELECT
    DB_NAME() AS database_name,
    name,
    type_desc,
    authentication_type_desc,
    CONVERT(UNIQUEIDENTIFIER, sid) AS mapped_client_id
FROM sys.database_principals
WHERE name = 'app-pharmaflow-sql-ingestion-dev';
```

Expected important values:

| Column | Value |
|---|---|
| database_name | free-sql-db-adil |
| name | app-pharmaflow-sql-ingestion-dev |
| type_desc | EXTERNAL_USER |
| authentication_type_desc | EXTERNAL |
| mapped_client_id | Application Client ID |

This confirmed that the external database principal existed in the correct database and its SID matched the Client ID.

# 5. JDBC Connectivity from Databricks

## 5.1 What is JDBC?

JDBC stands for Java Database Connectivity.

It is a standard interface that allows Java-based applications and engines such as Apache Spark to communicate with relational databases.

In our project, Spark uses the Microsoft SQL Server JDBC driver to connect to Azure SQL.

The communication flow:

```text
PySpark DataFrameReader
        |
        v
Spark JDBC Connector
        |
        v
Microsoft SQL Server JDBC Driver
        |
        v
Azure SQL Database
```

## 5.2 JDBC connection string

Our connection URL:

```python
SQL_SERVER = (
    "sql-pharmaflow-dev-adil.database.windows.net"
)

SQL_DATABASE = "free-sql-db-adil"

JDBC_URL = (
    f"jdbc:sqlserver://{SQL_SERVER}:1433;"
    f"databaseName={SQL_DATABASE};"
    "encrypt=true;"
    "trustServerCertificate=false;"
    "hostNameInCertificate=*.database.windows.net;"
    "loginTimeout=30;"
)
```

### Understanding the connection properties

| Property | Purpose |
|---|---|
| jdbc:sqlserver:// | Identifies the SQL Server JDBC protocol |
| Server hostname | Identifies the SQL endpoint |
| 1433 | Default SQL Server TCP port |
| databaseName | Selects the target database |
| encrypt=true | Encrypts network communication |
| trustServerCertificate=false | Requires certificate validation |
| hostNameInCertificate | Defines the expected certificate hostname |
| loginTimeout=30 | Sets the connection login timeout |

**Important:** The database name is part of the connection configuration. Connecting to the correct SQL server but selecting the wrong database can still result in a failed connection.

## 5.3 JDBC authentication properties

We used:

```python
JDBC_PROPERTIES = {
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "authentication": "ActiveDirectoryServicePrincipal",
    "user": CLIENT_ID,
    "password": CLIENT_SECRET,
    "fetchsize": "10000"
}
```

### Why ActiveDirectoryServicePrincipal?

This tells the Microsoft JDBC driver to authenticate using the application's Entra identity.

The Client ID identifies the application, while the Client Secret proves possession of its credential.

### What is fetchsize?

`fetchsize` controls the approximate number of rows requested per database fetch.

It can help tune data retrieval and reduce unnecessary round trips.

However, it is not the same as Spark partition count or JDBC parallelism.

For large tables, fetch size, database load, network throughput, and partitioning must be considered together.

# 6. Network and JDBC Troubleshooting

This connection required several troubleshooting steps.

## 6.1 DNS resolution

We tested:

```python
import socket

host = "sql-pharmaflow-dev-adil.database.windows.net"

print(socket.gethostbyname(host))
```

The hostname resolved successfully.

**Why test DNS?**

DNS converts a hostname into an IP address.

If DNS resolution fails, the Databricks cluster may not be able to locate the database endpoint.

## 6.2 TCP connectivity

```python
with socket.create_connection(
    (host, 1433),
    timeout=10
):
    print("TCP CONNECTION: SUCCESS")
```

Result:

```text
TCP CONNECTION: SUCCESS
```

**Why test TCP separately?**

A successful TCP connection confirms that the endpoint is reachable on the specified port.

However, TCP connectivity does not prove that database authentication or authorization will succeed.

## 6.3 JDBC driver verification

We loaded the driver:

```python
driver_class = spark._jvm.java.lang.Class.forName(
    "com.microsoft.sqlserver.jdbc.SQLServerDriver"
)
```

Driver JAR:

```text
mssql-jdbc-12.8.0.jre11.jar
```

This confirmed that the Microsoft SQL Server JDBC driver was available.

## 6.4 Error 18456

Initially, we encountered:

```text
Login failed for user '<token-identified principal>'
Error Code: 18456
```

The direct JDBC test exposed the underlying SQL Server exception.

This indicated that the connection reached the database authentication stage, but SQL Server rejected the login.

We investigated:

1. JDBC driver availability.
2. Network connectivity.
3. Service principal credentials.
4. Database principal creation.
5. Database name.
6. Database-level permissions.

## 6.5 Actual root cause

The JDBC URL initially referenced:

```text
sqldb-pharmaflow-dev
```

But the actual database created in Azure was:

```text
free-sql-db-adil
```

After correcting the database name and using the actual database containing the external user, the JDBC connection succeeded.

**Key engineering lesson:**

Do not immediately recreate credentials, change firewall rules, or grant additional permissions when JDBC fails.

Troubleshoot systematically:

```text
DNS
  |
TCP connectivity
  |
JDBC driver
  |
Entra authentication
  |
Database selection
  |
Database principal
  |
Database permissions
```

# 7. Reading SQL Tables Using PySpark

After establishing JDBC connectivity, we ingested four relational tables.

Source tables:

```python
SOURCE_TABLES = [
    "customers",
    "suppliers",
    "purchase_orders",
    "purchase_order_lines"
]
```

We used:

```python
sql_dataframes = {}

for table_name in SOURCE_TABLES:

    df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"dbo.{table_name}")
        .options(**JDBC_PROPERTIES)
        .load()
    )

    sql_dataframes[table_name] = df
```

### Why use a dictionary of DataFrames?

Instead of creating four separate variables, we store the DataFrames in a dictionary.

This allows us to:

- Reuse the same ingestion logic.
- Loop over source tables.
- Apply common validation.
- Generate consistent metadata.
- Extend ingestion to additional tables easily.

This is an early step toward metadata-driven ingestion.

### Why use `dbtable`?

The `dbtable` option specifies the database table Spark should read.

For example:

```python
.option("dbtable", "dbo.customers")
```

Spark retrieves the table through JDBC and creates a DataFrame.

An alternative is the `query` option when a custom SQL query is required.

# 8. Source Validation and Record Counts

We calculated source record counts:

```python
for table_name, df in sql_dataframes.items():

    record_count = df.count()

    print(table_name, record_count)
    df.printSchema()
```

**Why perform this validation?**

A successful JDBC connection does not guarantee that every expected table was loaded correctly.

We need to confirm:

- All required tables are accessible.
- Expected columns are present.
- Data types are appropriate.
- Record counts are available.
- No source table was accidentally skipped.

Record counts also provide a baseline for reconciliation after landing.

Important: `count()` is a Spark action. It triggers execution rather than simply defining a lazy transformation.

# 9. Ingestion Metadata

We generated an ingestion date and unique run ID.

Example pattern:

```python
RUN_ID = (
    RUN_TIMESTAMP.strftime("%Y%m%dT%H%M%S")
    + "_"
    + uuid.uuid4().hex[:8]
)
```

We added the following metadata columns:

| Column | Purpose |
|---|---|
| `_source_system` | Identifies the source system |
| `_source_table` | Identifies the originating table |
| `_ingestion_timestamp` | Records ingestion execution time |
| `_ingestion_date` | Identifies the ingestion date |
| `_run_id` | Identifies the ingestion run |

Example:

```python
output_df = (
    df
    .withColumn("_source_system", F.lit("azure_sql"))
    .withColumn("_source_table", F.lit(table_name))
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_ingestion_date", F.lit(INGESTION_DATE))
    .withColumn("_run_id", F.lit(RUN_ID))
)
```

### Why add ingestion metadata?

Imagine a production issue occurs three days after ingestion.

An engineer needs to answer:

- Which source produced this record?
- Which ingestion run processed it?
- When was it loaded?
- Which table did it originate from?

Without metadata, debugging becomes much harder.

This information also supports auditability, replay, and operational monitoring.

# 10. ADLS Gen2 Landing Layer

We wrote the extracted data into the landing container.

Our storage account:

`stpharmaflowdev276499`

Container:

`landing`

The directory layout:

```text
landing/
└── azure_sql/
    └── ingestion_date=YYYY-MM-DD/
        └── run_id=<unique_run_id>/
            ├── customers/
            ├── suppliers/
            ├── purchase_orders/
            └── purchase_order_lines/
```

### Why use ingestion-date partitioning?

Partitioning helps organize files by ingestion time.

It makes it easier to:

- Locate a specific run.
- Identify historical snapshots.
- Replay a previous ingestion.
- Separate data from different execution dates.
- Manage retention and cleanup.

The run ID adds uniqueness within an ingestion date.

### Why use Parquet?

We chose Parquet as the landing format.

Parquet is a columnar file format.

Advantages:

1. Column-oriented storage.
2. Efficient compression.
3. Efficient analytical reads.
4. Schema information stored with the file.
5. Good compatibility with Spark and other analytical engines.

CSV is useful for interchange and human inspection, but Parquet is generally more efficient for analytical processing.

### Writing the data

```python
(
    output_df.write
    .format("parquet")
    .mode("errorifexists")
    .save(target_path)
)
```

**Why `errorifexists`?**

It prevents accidentally overwriting an existing run directory.

This is a simple safeguard against unintended data loss.

In production, retries and idempotency should be designed explicitly rather than relying only on this write mode.

# 11. Reconciliation: Source vs Landing

After writing Parquet, we read it back and compared record counts.

```python
landed_df = spark.read.parquet(target_path)

source_count = source_df.count()
landed_count = landed_df.count()
```

Validation condition:

```python
status = (
    "PASS"
    if source_count == landed_count
    else "FAIL"
)
```

### Why reconcile?

A successful write operation alone is insufficient evidence of correct ingestion.

For example:

| Source | Landed | Result |
|---:|---:|---|
| 1,000 | 1,000 | PASS |
| 1,000 | 950 | FAIL |
| 1,000 | 1,050 | FAIL |

Reconciliation identifies missing or unexpected records by comparing counts.

**Important limitation:** Equal record counts do not prove that every record is identical. Production-grade reconciliation should also include primary-key checks, duplicate detection, null checks, and possibly checksums or aggregate comparisons.

# 12. Full Load vs Incremental Load

Our Day 4 implementation is a full snapshot ingestion.

This means we read the complete contents of the four source tables.

### Full load

```text
Read all source records
        |
        v
Write complete snapshot
        |
        v
Validate destination
```

Advantages:

- Simple implementation.
- Easy initial baseline.
- Useful for smaller reference tables.
- Straightforward recovery.

Disadvantages:

- Re-reads unchanged records.
- Can increase database load.
- Increases network traffic.
- Becomes expensive for large tables.

### Incremental load

An incremental pipeline reads only records that have changed since the previous successful ingestion.

For example:

```sql
SELECT *
FROM dbo.customers
WHERE modified_at > @last_successful_watermark;
```

This requires a reliable change-tracking column or another change-detection mechanism.

We will implement proper watermark-based ingestion, idempotency, and recovery in the later incremental-load phase of PharmaFlow.

Do not assume that every source table supports incremental extraction; first verify its change-tracking columns and update semantics.

# 13. Production Engineering Considerations

Our implementation establishes basic JDBC connectivity and a full snapshot landing process. It is not yet a complete enterprise ingestion framework.

The following improvements belong in later project phases:

| Area | Production improvement |
|---|---|
| Authentication | Managed identity or workload identity federation where supported |
| Secrets | Centralized secret governance and rotation |
| Incremental ingestion | Watermarks or CDC |
| Parallel extraction | Controlled JDBC partitioning |
| Reliability | Retries, checkpoints and idempotent writes |
| Observability | Centralized ingestion audit and alerts |
| Data quality | Schema, null, duplicate and referential-integrity checks |
| Scalability | JDBC fetch-size and partition tuning |
| Recovery | Run-based replay and backfill |
| Orchestration | Azure Data Factory master/child pipelines |

### JDBC parallelism warning

Spark can read JDBC tables in parallel when configured with partitioning options such as:

- `partitionColumn`
- `lowerBound`
- `upperBound`
- `numPartitions`

However, each partition may create a separate database connection.

Uncontrolled parallelism can overload the operational SQL database.

For our learning environment, we deliberately started with sequential table reads.

# 14. Troubleshooting Reference

| Symptom | Investigation |
|---|---|
| DNS resolution failure | Check hostname and DNS |
| TCP timeout | Check networking and firewall |
| Driver class not found | Verify JDBC driver availability |
| Error 18456 | Investigate SQL authentication and principal mapping |
| Wrong database | Verify `databaseName` in JDBC URL |
| Permission denied | Verify database grants |
| Source count mismatch | Check extraction and landing logic |
| Existing destination path | Check run ID and write mode |

A particularly important lesson from Day 4:

**Separate connectivity, authentication, authorization, and data correctness into independent troubleshooting stages.**

This avoids unnecessary changes to working infrastructure.

# 15. Day 4 Completion Summary

Completed activities:

- Azure SQL connectivity established.
- Microsoft Entra service principal configured.
- Databricks secret scope used for credentials.
- External database user created.
- Least-privilege SELECT access configured.
- JDBC driver verified.
- DNS and TCP connectivity tested.
- JDBC connection successfully established.
- Four relational source tables read through PySpark.
- Source schemas and record counts inspected.
- Ingestion metadata added.
- Parquet files written to ADLS Gen2 landing.
- Source-to-landing reconciliation performed.
- Failure handling tested.

## Run Information

Complete these fields from the successful notebook output before committing:

| Field | Value |
|---|---|
| Ingestion date | Record actual notebook value |
| Run ID | Record actual generated RUN_ID |
| Landing root | `landing/azure_sql/` |
| Source tables | 4 |
| Total source records | Record actual total |
| Reconciliation | Record actual result |
| Cluster | Existing dedicated single-node cluster |

# 16. Key Interview Questions

**Q1. Why did you use JDBC to connect Azure Databricks to Azure SQL?**

JDBC provides a standard database connectivity interface that allows Spark to read relational source data into distributed DataFrames. We used the Microsoft SQL Server JDBC driver and service principal authentication.

**Q2. What is the difference between authentication and authorization?**

Authentication verifies the identity of the application. Authorization determines which database objects and operations that identity can access.

**Q3. Why use a service principal instead of personal credentials?**

A service principal provides a dedicated application identity for automated workloads. It avoids depending on an individual user's interactive credentials.

**Q4. Why store credentials in a Databricks secret scope?**

It separates sensitive credentials from notebook code and reduces the risk of accidental exposure.

**Q5. Why use Parquet instead of CSV?**

Parquet is a columnar format that supports compression and efficient analytical reads. It is better suited to Spark-based analytical workloads.

**Q6. What is the purpose of an ingestion run ID?**

It uniquely identifies a pipeline execution. This helps with debugging, auditability, replay, and separating data from different runs.

**Q7. What is the difference between full and incremental ingestion?**

Full ingestion reads the entire source dataset. Incremental ingestion reads only new or modified records based on a watermark, CDC, or another change-detection mechanism.

**Q8. Does successful TCP connectivity mean JDBC will work?**

No. TCP connectivity proves network reachability, not successful authentication, database selection, or authorization.

**Q9. Why can JDBC parallelism be dangerous?**

Each partition may establish a separate database connection. Excessive parallelism can put unnecessary pressure on the source database.

**Q10. Does matching source and destination record counts guarantee data correctness?**

No. Count reconciliation detects certain discrepancies, but it cannot guarantee record-level equality. Additional checks such as key validation, duplicate detection, and aggregate comparisons are necessary.

---

# 17. Final Engineering Takeaway

Day 4 established an important enterprise data engineering capability: extracting relational data securely and landing it in a data lake.

The most important learning was not simply how to call `.format("jdbc")`.

It was understanding the complete ingestion path:

1. Establish application identity.
2. Authenticate securely.
3. Authorize access at the database level.
4. Establish network connectivity.
5. Read source data using JDBC.
6. Attach operational metadata.
7. Persist data in a suitable analytical format.
8. Reconcile source and destination.
9. Preserve execution information for future troubleshooting.

This foundation will support our next ingestion, transformation, orchestration, and incremental processing stages in PharmaFlow.

**Day 4 completed — Azure SQL to ADLS Gen2 ingestion.**