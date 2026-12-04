 
# PharmaFlow — Day 2: Synthetic Data Generation and ADLS Landing

**Project:** PharmaFlow Enterprise Data Engineering Platform  
**Day:** 02 of 25  
**Focus:** Synthetic master and transactional data generation, data validation, Git version control, and ADLS Gen2 landing  
**Environment:** Azure Databricks, PySpark, Python, ADLS Gen2, Unity Catalog, GitHub  
**Source system:** Simulated Vendor ERP, POS, Procurement, Inventory and Warehouse Management systems  
**Data classification:** Synthetic data only — no real patient or customer information

---

## 1. Day 2 Objectives

The objective of Day 2 was to build a realistic source-data foundation for the PharmaFlow enterprise data platform.

We needed to:

1. Generate pharmaceutical master data.
2. Generate operational transactional data.
3. Establish primary-key and foreign-key relationships.
4. Implement data-quality validations.
5. Build reusable Python generator modules.
6. Commit the source code to GitHub.
7. Upload generated CSV files into ADLS Gen2 Landing.
8. Verify record counts after upload.
9. Clean temporary files from Databricks.

The generated datasets will become the source for subsequent Bronze, Silver and Gold data engineering pipelines.

---

## 2. Overall Architecture

The Day 2 architecture:

**Python Data Generators → Local Databricks Driver Storage → ADLS Gen2 Landing**

The source code is maintained separately in GitHub.

### Components

| Component | Responsibility |
|---|---|
| Python | Generate synthetic source records |
| Databricks | Execute generators and validations |
| Local `/tmp` | Temporary CSV generation storage |
| ADLS Gen2 | Durable raw-data landing |
| GitHub | Version control for generator code |
| Unity Catalog | Catalog and schema foundation for later processing |

### Storage account

- Storage account: `stpharmaflowdev276499`
- Container: `landing`
- Storage type: Azure Data Lake Storage Gen2
- Hierarchical namespace: Enabled

---

## 3. Master Data Generation

Master data represents the core business entities maintained by an enterprise.

We generated four master datasets.

| Dataset | Records | Primary key |
|---|---:|---|
| Products | 10,000 | `product_id` |
| Suppliers | 500 | `supplier_id` |
| Stores | 100 | `store_id` |
| Warehouses | 10 | `warehouse_id` |
| **Total** | **10,610** | |

### 3.1 Products

**Purpose:** Maintain the pharmaceutical product catalogue.

Important columns:

- `product_id`
- `sku`
- `barcode`
- `product_name`
- `category`
- `manufacturer`
- `supplier_id`
- `unit_cost`
- `list_price`
- `currency`
- `prescription_required`
- `product_status`
- `effective_from`
- `created_at`
- `source_system`

Business use cases:

- Product-level sales analysis.
- Product profitability.
- Supplier-product relationships.
- Product price analysis.
- Product catalogue management.

### 3.2 Suppliers

**Purpose:** Maintain pharmaceutical vendor information.

Important columns:

- `supplier_id`
- `supplier_name`
- `supplier_type`
- `city`
- `state`
- `country`
- `contact_email`
- `supplier_status`
- `onboarding_date`
- `created_at`
- `source_system`

Business use cases:

- Supplier performance.
- Procurement analytics.
- Vendor distribution analysis.
- Supplier onboarding analysis.

### 3.3 Stores

**Purpose:** Maintain retail pharmacy branch information.

Important columns:

- `store_id`
- `store_name`
- `city`
- `state`
- `country`
- `warehouse_id`
- `store_type`
- `opening_date`
- `store_status`
- `created_at`
- `source_system`

Business use cases:

- Store-level sales reporting.
- Store inventory analysis.
- Warehouse-to-store relationships.

### 3.4 Warehouses

**Purpose:** Maintain distribution and storage facility information.

Important columns:

- `warehouse_id`
- `warehouse_name`
- `city`
- `state`
- `country`
- `warehouse_type`
- `capacity_units`
- `warehouse_status`
- `created_at`
- `source_system`

Business use cases:

- Warehouse capacity monitoring.
- Distribution analysis.
- Inventory allocation.

---

## 4. Transactional Data Generation

After master data generation, we implemented a separate transactional generator.

The six transactional datasets represent business operations.

| Dataset | Target records | Primary key |
|---|---:|---|
| Inventory | 100,000 | `inventory_id` |
| Sales | 250,000 | `sales_id` |
| Purchase Orders | 20,000 | `purchase_order_id` |
| Purchase Order Lines | 60,000 | `purchase_order_line_id` |
| Goods Receipts | 25,000 | `goods_receipt_id` |
| Product Price History | 30,000 | `price_history_id` |
| **Total** | **485,000** | |

### 4.1 Inventory

Represents inventory snapshots across stores and warehouses.

Important columns:

- `inventory_id`
- `product_id`
- `location_type`
- `store_id`
- `warehouse_id`
- `quantity_on_hand`
- `reserved_quantity`
- `available_quantity`
- `reorder_level`
- `unit_cost`
- `inventory_value`
- `snapshot_date`
- `created_at`
- `source_system`

Business rule:

`available_quantity = quantity_on_hand - reserved_quantity`

Inventory value:

`inventory_value = quantity_on_hand × unit_cost`

The generated inventory data represents a snapshot, not a historical stock movement ledger.

### 4.2 Sales

Represents retail pharmacy sales transactions.

Important columns:

- `sales_id`
- `product_id`
- `store_id`
- `transaction_date`
- `quantity`
- `unit_price`
- `discount_percentage`
- `discount_amount`
- `gross_amount`
- `net_amount`
- `currency`
- `payment_method`
- `sales_channel`
- `transaction_status`
- `created_at`
- `source_system`

Business rules:

`gross_amount = quantity × unit_price`

`discount_amount = gross_amount × discount_percentage / 100`

`net_amount = gross_amount - discount_amount`

Payment methods generated:

- CASH
- UPI
- CARD
- NET_BANKING

Sales channels:

- IN_STORE
- ONLINE

### 4.3 Purchase Orders

Represents orders placed with pharmaceutical suppliers.

Important columns:

- `purchase_order_id`
- `supplier_id`
- `warehouse_id`
- `order_date`
- `expected_delivery_date`
- `purchase_order_status`
- `currency`
- `created_at`
- `source_system`

### 4.4 Purchase Order Lines

Represents individual products ordered within a purchase order.

Important columns:

- `purchase_order_line_id`
- `purchase_order_id`
- `product_id`
- `quantity_ordered`
- `unit_cost`
- `line_total`
- `currency`
- `created_at`
- `source_system`

Business rule:

`line_total = quantity_ordered × unit_cost`

The generator creates three product lines for each purchase order.

Therefore:

20,000 purchase orders × 3 lines = 60,000 purchase-order lines.

### 4.5 Goods Receipts

Represents products received against purchase orders.

Important columns:

- `goods_receipt_id`
- `purchase_order_id`
- `receipt_date`
- `receipt_status`
- `quantity_received`
- `warehouse_id`
- `created_at`
- `source_system`

### 4.6 Product Price History

Represents historical product cost and selling-price versions.

Important columns:

- `price_history_id`
- `product_id`
- `price_version`
- `unit_cost`
- `list_price`
- `currency`
- `effective_from`
- `created_at`
- `source_system`

Three price versions are generated for each product.

Business use cases:

- Historical price analysis.
- Price-change tracking.
- Slowly Changing Dimension Type 2 practice.
- Effective-date-based reporting.

---

## 5. Data Model and Relationships

The master and transactional datasets are connected through business keys.

### Master relationships

- `products.supplier_id` references `suppliers.supplier_id`.
- `stores.warehouse_id` references `warehouses.warehouse_id`.

### Transactional relationships

- `inventory.product_id` references `products.product_id`.
- Inventory records reference either a valid store or warehouse.
- `sales.product_id` references `products.product_id`.
- `sales.store_id` references `stores.store_id`.
- `purchase_orders.supplier_id` references `suppliers.supplier_id`.
- `purchase_orders.warehouse_id` references `warehouses.warehouse_id`.
- `purchase_order_lines.purchase_order_id` references `purchase_orders.purchase_order_id`.
- `purchase_order_lines.product_id` references `products.product_id`.
- `goods_receipts.purchase_order_id` references `purchase_orders.purchase_order_id`.
- `product_price_history.product_id` references `products.product_id`.

These relationships help simulate enterprise relational data and prepare the platform for dimensional modelling.

---

## 6. Python Code Structure

The project uses separate Python modules for reusable responsibilities.

```text
pharmaflow-data-engineering/
│
├── src/
│   └── generators/
│       ├── __init__.py
│       ├── config.py
│       ├── master_data_generator.py
│       ├── transactional_data_generator.py
│       └── validators.py
│
├── databricks/
│   └── notebooks/
│       └── day02_master_data_generation/
│
├── infrastructure/
├── adf/
├── tests/
├── config/
├── docs/
└── README.md
```

### Module responsibilities

| File | Responsibility |
|---|---|
| `config.py` | Generator configuration and reference values |
| `master_data_generator.py` | Generates four master datasets |
| `transactional_data_generator.py` | Generates six transactional datasets |
| `validators.py` | Validates master data |
| Day 2 notebook | Executes generation and validation |

The transactional generator uses a seeded random-number generator for reproducibility.

Example:

```python
rng = random.Random(42)
```

A fixed seed makes repeated generation with the same inputs and code reproducible.

---

## 7. Data Quality and Validation

Validation was performed before data was uploaded to ADLS.

### Master data validations

- Primary-key uniqueness.
- Mandatory-field checks.
- Supplier foreign-key validation.
- Warehouse foreign-key validation.
- Positive prices.
- List price greater than or equal to unit cost.

### Transactional data validations

- Primary-key uniqueness.
- Product foreign-key validation.
- Supplier foreign-key validation.
- Store foreign-key validation.
- Warehouse foreign-key validation.
- Purchase-order relationship validation.
- Purchase-order line-total calculation.
- Non-negative quantity checks.
- Expected record-count checks.

### Execution result

The transactional generator returned:

```text
inventory: 100,000 records
sales: 250,000 records
purchase_orders: 20,000 records
purchase_order_lines: 60,000 records
goods_receipts: 25,000 records
product_price_history: 30,000 records

Validation:
PASS
```

The master-data validation and record-count checks also completed successfully.

### Important remaining validation improvements

The first generator version establishes referential integrity but does not yet implement every real-world business constraint.

The following improvements should be addressed in subsequent iterations:

1. Reconcile goods-receipt quantities with individual purchase-order lines.
2. Make purchase-order status consistent with receipt activity.
3. Validate that expected delivery dates and actual receipt dates follow business rules.
4. Validate price-history effective-date ordering and overlapping periods.
5. Validate that product prices are positive and list price is not below unit cost.
6. Add duplicate business-event and transaction checks.
7. Implement inventory movement and historical stock reconciliation.

These will be valuable for Silver-layer data-quality rules.

---

## 8. GitHub Version Control

The generator code was committed to the PharmaFlow GitHub repository.

Repository:

https://github.com/Aadil1720/pharmaflow-data-engineering

### Master generator commit

Commit:

`650b0bc`

Message:

`feat(day02): add synthetic master data generators and validation`

### Transactional generator commit

The transactional generator was also committed and pushed successfully, as confirmed during the session.

The generated CSV files were not committed to GitHub.

### Git commands used

```bash
git status

git add src/generators/transactional_data_generator.py

git diff --cached --check

git commit -m "feat(day02): add transactional data generator"

git push origin main
```

**Engineering principle:** Source code belongs in Git; generated operational data belongs in data storage such as ADLS.

---

## 9. ADLS Gen2 Landing Architecture

The generated data was uploaded to the existing ADLS Gen2 landing container.

### Master data landing path

```text
landing/
└── vendor_erp/
    └── master_data/
        └── ingestion_date=<date>/
            └── run_id=<run_id>/
                ├── products/
                ├── suppliers/
                ├── stores/
                ├── warehouses/
                └── manifest.json
```

### Transactional data landing path

```text
landing/
└── vendor_erp/
    └── transactional_data/
        └── ingestion_date=<date>/
            └── run_id=<run_id>/
                ├── inventory/
                ├── sales/
                ├── purchase_orders/
                ├── purchase_order_lines/
                ├── goods_receipts/
                ├── product_price_history/
                └── manifest.json
```

The exact run IDs and paths should be recorded from the notebook execution output.

### Why ingestion-date partitioning?

It enables:

- Identification of individual ingestion runs.
- Historical raw-data retention.
- Backfills.
- Data replay.
- Easier operational investigation.
- Separation of different ingestion executions.

### Why unique run IDs?

A unique run ID prevents an ingestion from unintentionally overwriting an earlier run.

It also helps associate files with their manifests and audit records.

---

## 10. Manifest and Ingestion Metadata

Each ingestion run uses a `manifest.json` file.

The manifest records:

- Project name.
- Source system.
- Dataset group.
- Run ID.
- Ingestion date.
- Ingestion timestamp.
- File format.
- Dataset names.
- File names.
- ADLS paths.
- Expected record counts.
- File sizes.

The manifest provides a basic record of what the ingestion process produced and uploaded.

In a later iteration, we can extend it with:

- File checksum.
- Schema version.
- Generator version.
- Source watermark.
- Validation status.
- Actual uploaded row count.
- Pipeline execution ID.

---

## 11. ADLS Upload and Reconciliation

The generated CSVs were initially written to the Databricks driver's local temporary storage:

```text
/tmp/pharmaflow/day02/
```

The files were then copied to ADLS using:

```python
dbutils.fs.cp(
    source_uri,
    destination_file
)
```

The uploaded files were read back using Spark:

```python
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(adls_file)
)

actual_count = df.count()
```

We compared the actual ADLS count with the expected generated record count.

### Master data reconciliation

| Dataset | Expected records |
|---|---:|
| Products | 10,000 |
| Suppliers | 500 |
| Stores | 100 |
| Warehouses | 10 |
| **Total** | **10,610** |

All four datasets returned PASS in the shared verification output.

### Transactional data reconciliation

| Dataset | Expected records |
|---|---:|
| Inventory | 100,000 |
| Sales | 250,000 |
| Purchase Orders | 20,000 |
| Purchase Order Lines | 60,000 |
| Goods Receipts | 25,000 |
| Product Price History | 30,000 |
| **Total** | **485,000** |

The transactional generator returned PASS. The ADLS upload and cleanup were reported completed; retain the actual ADLS reconciliation output as execution evidence.

### Overall dataset volume

10,610 master records + 485,000 transactional records = **495,610 records**.

---

## 12. Temporary File Cleanup

The generated files were temporarily stored in:

```text
/tmp/pharmaflow/day02/
```

After successful ADLS landing and verification, temporary CSV files were deleted.

Example cleanup:

```python
import shutil

shutil.rmtree(
    "/tmp/pharmaflow/day02/transactional_data"
)
```

The master-data temporary directory was also deleted after its ADLS upload.

### Important distinction

| Location | Retention |
|---|---|
| Databricks `/tmp` generated CSVs | Disposable |
| ADLS Landing | Retain as raw source data |
| GitHub generator source code | Retain in version control |
| ADLS manifests | Retain for audit and traceability |

Local driver storage is temporary. It is not a durable storage solution.

---

## 13. Important Data Engineering Concepts Learned

### 13.1 Master data vs transactional data

Master data describes business entities such as products, suppliers, stores and warehouses.

Transactional data captures business events such as sales, purchase orders and goods receipts.

### 13.2 Primary key

A primary key uniquely identifies a record.

Example:

`product_id = PRD0000001`

### 13.3 Foreign key

A foreign key connects records between datasets.

Example:

`products.supplier_id` references `suppliers.supplier_id`.

### 13.4 Referential integrity

Every foreign-key value must reference an existing parent record.

This prevents orphan records.

### 13.5 Deterministic data generation

Using a fixed random seed makes test-data generation reproducible, assuming the same inputs, code and random-call sequence.

### 13.6 Raw landing zone

The landing zone stores source data before Bronze transformations.

Original files should be preserved so that data can be reprocessed if downstream logic changes.

### 13.7 Idempotency

A pipeline is idempotent when rerunning it does not create unintended duplicate results or corrupt existing data.

Unique ingestion run IDs help isolate runs, but they do not alone guarantee idempotency. A later ingestion framework must track processed files and handle retries deliberately.

### 13.8 Reconciliation

Reconciliation compares expected and actual data results.

For this project, record-count reconciliation was performed between generated source datasets and their ADLS copies.

---

## 14. Day 2 Operational Checklist

- [x] Master-data generator created.
- [x] Four master datasets generated.
- [x] Master-data validation completed.
- [x] Master generator committed to GitHub.
- [x] Master CSV files uploaded to ADLS.
- [x] Master-data record counts verified.
- [x] Transactional generator created.
- [x] Six transactional datasets generated.
- [x] Transactional validation returned PASS.
- [x] Transactional generator committed to GitHub.
- [x] Transactional CSV files uploaded to ADLS.
- [x] Temporary generated files cleaned up.

**Evidence to retain:** Git commit hashes, ADLS run IDs, manifests, record-count reconciliation output, and the successful validation output.

---

## 15. Day 3 Preview — Bronze Ingestion

Day 3 will consume the ten datasets from ADLS Landing and load them into Delta tables in Unity Catalog.

Target architecture:

```text
ADLS Gen2 Landing
        |
        v
Databricks PySpark Ingestion
        |
        v
Schema Validation
        |
        v
Metadata Enrichment
        |
        v
Bronze Delta Tables
        |
        v
Unity Catalog
pharmaflow_dev.bronze
```

We will implement:

1. Reusable CSV ingestion functions.
2. Explicit schema definitions.
3. Source-file metadata.
4. Ingestion timestamps and run IDs.
5. Delta table creation.
6. Data-quality checks.
7. Row-count reconciliation.
8. Error handling and audit logging.

### Day 2 final outcome

We established a reproducible synthetic source-data foundation containing 10 datasets and 495,610 generated records, with source code versioned in GitHub and raw files landed in ADLS Gen2.

This is the foundation for building the Bronze ingestion framework on Day 3.

---

**Documentation status:** Day 2 implementation notes. Update the actual ingestion run IDs, commit hashes and verification evidence in the project repository before treating this document as the final operational record.
