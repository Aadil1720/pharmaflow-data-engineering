# ADR-001: PharmaFlow Platform Architecture

## Document Information

| Property | Value |
|---|---|
| ADR ID | ADR-001 |
| Status | Accepted |
| Date | 2026-12-04 |
| Environment | Development |
| Region | Central India |

## 1. Context

PharmaFlow is an enterprise-style Azure Data Engineering Lakehouse project designed to demonstrate reliable data ingestion, transformation, orchestration, data quality, governance and monitoring.

The development environment uses an Azure Free Trial with limited compute quota and a fixed credit budget.

## 2. Architecture Decisions

### 2.1 Azure Region
- Primary region: Central India.
- Existing project resources remain in the same region.
- Region migration is deferred unless capacity constraints prevent development.

### 2.2 Data Lake
- Storage: Azure Data Lake Storage Gen2.
- Hierarchical namespace: Enabled.
- Storage account: `stpharmaflowdev276499`.

Containers:
- landing
- bronze
- silver
- gold
- quarantine
- checkpoints
- managed

### 2.3 Processing Platform
- Platform: Azure Databricks.
- Workspace: `dbw-pharmaflow-dev`.
- Processing engine: Apache Spark and PySpark.
- Development compute: Single-node All-purpose compute.
- Auto-termination: 10 minutes.

### 2.4 Data Governance
- Governance: Unity Catalog.
- Catalog: `pharmaflow_dev`.
- Schemas: bronze, silver, gold and ops.
- Storage authentication: Azure managed identity through Access Connector.

### 2.5 Orchestration
- Azure Data Factory will orchestrate ingestion and processing.
- Databricks will perform data transformations.
- ADF Mapping Data Flows are excluded due to compute constraints.

### 2.6 Security
- Prefer managed identities over embedded credentials.
- Apply least-privilege Azure RBAC.
- Never commit secrets, tokens or credentials to GitHub.
- Use Unity Catalog for data access governance.

## 3. Constraints

- Azure Free Trial credit budget.
- Four-vCPU quota.
- No multi-node Databricks clusters.
- No always-on compute.
- Streaming workloads must terminate automatically.
- Avoid unnecessary paid services and infrastructure.

## 4. Consequences

### Positive
- Cost-controlled development environment.
- Centralized data governance.
- Reproducible infrastructure decisions.
- Clear separation of landing, bronze, silver and gold layers.

### Trade-offs
- Limited parallel compute capacity.
- Some enterprise networking and governance features are deferred.
- Development compute is not representative of production scale.

## 5. Future Considerations

Evaluate production-grade networking, CI/CD, automated monitoring, advanced governance and scalable compute when the project moves beyond the constrained development environment.