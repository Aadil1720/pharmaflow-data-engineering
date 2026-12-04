from pathlib import Path
from datetime import date, datetime, timedelta, timezone
import csv
import random


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

RANDOM_SEED = 42

OUTPUT_DIR = Path(
    "/tmp/pharmaflow/day02/transactional_data"
)

AS_OF_DATE = date(2026, 12, 4)

START_DATE = date(2025, 1, 1)

TARGET_COUNTS = {
    "inventory": 100_000,
    "sales": 250_000,
    "purchase_orders": 20_000,
    "purchase_order_lines": 60_000,
    "goods_receipts": 25_000,
    "product_price_history": 30_000,
}


# ---------------------------------------------------------
# COMMON UTILITIES
# ---------------------------------------------------------

def random_date(rng, start_date, end_date):
    """Return a random date within an inclusive date range."""

    days = (end_date - start_date).days

    return start_date + timedelta(
        days=rng.randint(0, days)
    )


def random_timestamp(rng, event_date):
    """Generate a synthetic UTC timestamp on a given date."""

    timestamp = datetime(
        event_date.year,
        event_date.month,
        event_date.day,
        rng.randint(0, 23),
        rng.randint(0, 59),
        rng.randint(0, 59),
        tzinfo=timezone.utc
    )

    return timestamp.isoformat()


def write_csv(records, output_path):
    """Write records to CSV and return file metadata."""

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    if not records:
        raise ValueError(
            f"No records available for {output_path.name}"
        )

    with open(
        output_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(records[0].keys())
        )

        writer.writeheader()
        writer.writerows(records)

    return {
        "file_name": output_path.name,
        "record_count": len(records),
        "file_size_bytes": output_path.stat().st_size
    }


# ---------------------------------------------------------
# MASTER DATA LOOKUPS
# ---------------------------------------------------------

def prepare_master_lookups(master_data):

    required_datasets = [
        "products",
        "suppliers",
        "stores",
        "warehouses"
    ]

    for dataset in required_datasets:

        if dataset not in master_data:
            raise ValueError(
                f"Missing master dataset: {dataset}"
            )

        if not master_data[dataset]:
            raise ValueError(
                f"Master dataset is empty: {dataset}"
            )

    products = master_data["products"]
    suppliers = master_data["suppliers"]
    stores = master_data["stores"]
    warehouses = master_data["warehouses"]

    return {
        "products": products,
        "suppliers": suppliers,
        "stores": stores,
        "warehouses": warehouses,

        "products_by_id": {
            row["product_id"]: row
            for row in products
        },

        "suppliers_by_id": {
            row["supplier_id"]: row
            for row in suppliers
        },

        "stores_by_id": {
            row["store_id"]: row
            for row in stores
        },

        "warehouses_by_id": {
            row["warehouse_id"]: row
            for row in warehouses
        }
    }


# ---------------------------------------------------------
# 1. INVENTORY GENERATION
# ---------------------------------------------------------

def generate_inventory(lookups, rng):

    products = lookups["products"]
    stores = lookups["stores"]
    warehouses = lookups["warehouses"]

    product_count = len(products)
    store_count = len(stores)
    warehouse_count = len(warehouses)

    # Create unique product-location combinations.
    population_size = (
        product_count * store_count
        + product_count * warehouse_count
    )

    selected_keys = rng.sample(
        range(population_size),
        TARGET_COUNTS["inventory"]
    )

    records = []

    for index, key in enumerate(selected_keys, start=1):

        if key < product_count * store_count:

            location_index = key // product_count
            product_index = key % product_count

            location = stores[location_index]

            location_type = "STORE"
            store_id = location["store_id"]
            warehouse_id = None

        else:

            warehouse_key = (
                key - product_count * store_count
            )

            location_index = (
                warehouse_key // product_count
            )

            product_index = (
                warehouse_key % product_count
            )

            location = warehouses[location_index]

            location_type = "WAREHOUSE"
            store_id = None
            warehouse_id = location["warehouse_id"]

        product = products[product_index]

        quantity_on_hand = rng.randint(0, 500)
        reserved_quantity = rng.randint(
            0,
            min(quantity_on_hand, 50)
        )

        available_quantity = (
            quantity_on_hand - reserved_quantity
        )

        records.append({

            "inventory_id": f"INV{index:08d}",

            "product_id": product["product_id"],

            "location_type": location_type,

            "store_id": store_id,

            "warehouse_id": warehouse_id,

            "quantity_on_hand": quantity_on_hand,

            "reserved_quantity": reserved_quantity,

            "available_quantity": available_quantity,

            "reorder_level": rng.randint(10, 100),

            "unit_cost": product["unit_cost"],

            "inventory_value": round(
                quantity_on_hand * product["unit_cost"],
                2
            ),

            "snapshot_date": AS_OF_DATE.isoformat(),

            "created_at": random_timestamp(
                rng,
                AS_OF_DATE
            ),

            "source_system": "inventory_management"
        })

    return records


# ---------------------------------------------------------
# 2. SALES GENERATION
# ---------------------------------------------------------

def generate_sales(lookups, rng):

    products = lookups["products"]
    stores = lookups["stores"]

    records = []

    for index in range(1, TARGET_COUNTS["sales"] + 1):

        product = rng.choice(products)
        store = rng.choice(stores)

        quantity = rng.randint(1, 5)

        unit_price = float(product["list_price"])

        discount_percentage = rng.choice([
            0, 0, 0, 5, 10, 15
        ])

        gross_amount = quantity * unit_price

        discount_amount = round(
            gross_amount * discount_percentage / 100,
            2
        )

        net_amount = round(
            gross_amount - discount_amount,
            2
        )

        sale_date = random_date(
            rng,
            START_DATE,
            AS_OF_DATE
        )

        records.append({

            "sales_id": f"SAL{index:09d}",

            "product_id": product["product_id"],

            "store_id": store["store_id"],

            "transaction_date": sale_date.isoformat(),

            "quantity": quantity,

            "unit_price": round(unit_price, 2),

            "discount_percentage": discount_percentage,

            "discount_amount": discount_amount,

            "gross_amount": round(gross_amount, 2),

            "net_amount": net_amount,

            "currency": "INR",

            "payment_method": rng.choice([
                "CASH",
                "UPI",
                "CARD",
                "NET_BANKING"
            ]),

            "sales_channel": rng.choice([
                "IN_STORE",
                "ONLINE"
            ]),

            "transaction_status": rng.choice([
                "COMPLETED",
                "COMPLETED",
                "COMPLETED",
                "RETURNED"
            ]),

            "created_at": random_timestamp(
                rng,
                sale_date
            ),

            "source_system": "pos_system"
        })

    return records


# ---------------------------------------------------------
# 3. PURCHASE ORDER GENERATION
# ---------------------------------------------------------

def generate_purchase_orders(lookups, rng):

    suppliers = lookups["suppliers"]
    warehouses = lookups["warehouses"]

    records = []

    # End dates leave room for goods receipts.
    latest_po_date = date(2026, 10, 31)

    for index in range(
        1,
        TARGET_COUNTS["purchase_orders"] + 1
    ):

        supplier = rng.choice(suppliers)
        warehouse = rng.choice(warehouses)

        order_date = random_date(
            rng,
            START_DATE,
            latest_po_date
        )

        expected_date = order_date + timedelta(
            days=rng.randint(3, 30)
        )

        records.append({

            "purchase_order_id": f"PO{index:08d}",

            "supplier_id": supplier["supplier_id"],

            "warehouse_id": warehouse["warehouse_id"],

            "order_date": order_date.isoformat(),

            "expected_delivery_date": expected_date.isoformat(),

            "purchase_order_status": rng.choice([
                "OPEN",
                "APPROVED",
                "PARTIALLY_RECEIVED",
                "CLOSED",
                "CANCELLED"
            ]),

            "currency": "INR",

            "created_at": random_timestamp(
                rng,
                order_date
            ),

            "source_system": "procurement_system"
        })

    return records


# ---------------------------------------------------------
# 4. PURCHASE ORDER LINE GENERATION
# ---------------------------------------------------------

def generate_purchase_order_lines(
    purchase_orders,
    lookups,
    rng
):

    products = lookups["products"]

    records = []

    index = 1

    # Exactly three lines per purchase order.
    for purchase_order in purchase_orders:

        selected_products = rng.sample(
            products,
            3
        )

        for product in selected_products:

            quantity_ordered = rng.randint(10, 500)

            unit_cost = float(product["unit_cost"])

            line_total = round(
                quantity_ordered * unit_cost,
                2
            )

            records.append({

                "purchase_order_line_id": (
                    f"POL{index:09d}"
                ),

                "purchase_order_id": (
                    purchase_order["purchase_order_id"]
                ),

                "product_id": product["product_id"],

                "quantity_ordered": quantity_ordered,

                "unit_cost": round(unit_cost, 2),

                "line_total": line_total,

                "currency": "INR",

                "created_at": purchase_order["created_at"],

                "source_system": "procurement_system"
            })

            index += 1

    return records


# ---------------------------------------------------------
# 5. GOODS RECEIPT GENERATION
# ---------------------------------------------------------

def generate_goods_receipts(
    purchase_orders,
    rng
):

    records = []

    for index in range(
        1,
        TARGET_COUNTS["goods_receipts"] + 1
    ):

        purchase_order = rng.choice(
            purchase_orders
        )

        order_date = date.fromisoformat(
            purchase_order["order_date"]
        )

        receipt_date = order_date + timedelta(
            days=rng.randint(1, 30)
        )

        records.append({

            "goods_receipt_id": f"GR{index:08d}",

            "purchase_order_id": (
                purchase_order["purchase_order_id"]
            ),

            "receipt_date": receipt_date.isoformat(),

            "receipt_status": rng.choice([
                "RECEIVED",
                "PARTIALLY_RECEIVED",
                "QUALITY_CHECK_PENDING"
            ]),

            "quantity_received": rng.randint(10, 500),

            "warehouse_id": (
                purchase_order["warehouse_id"]
            ),

            "created_at": random_timestamp(
                rng,
                receipt_date
            ),

            "source_system": "warehouse_management"
        })

    return records


# ---------------------------------------------------------
# 6. PRODUCT PRICE HISTORY GENERATION
# ---------------------------------------------------------

def generate_product_price_history(
    lookups,
    rng
):

    products = lookups["products"]

    records = []

    # Three historical price versions per product.
    for product in products:

        initial_date = date.fromisoformat(
            product["effective_from"]
        )

        base_cost = float(product["unit_cost"])
        base_price = float(product["list_price"])

        for version in range(1, 4):

            effective_date = initial_date + timedelta(
                days=(version - 1) * 180
            )

            if version == 1:

                unit_cost = base_cost
                list_price = base_price

            else:

                unit_cost = round(
                    base_cost * rng.uniform(0.95, 1.10),
                    2
                )

                list_price = round(
                    base_price * rng.uniform(0.95, 1.12),
                    2
                )

            records.append({

                "price_history_id": (
                    f"PH{len(records) + 1:09d}"
                ),

                "product_id": product["product_id"],

                "price_version": version,

                "unit_cost": unit_cost,

                "list_price": list_price,

                "currency": "INR",

                "effective_from": effective_date.isoformat(),

                "created_at": random_timestamp(
                    rng,
                    effective_date
                ),

                "source_system": "vendor_erp"
            })

    return records


# ---------------------------------------------------------
# VALIDATION
# ---------------------------------------------------------

def validate_transactional_data(
    datasets,
    master_data
):

    errors = []

    product_ids = {
        row["product_id"]
        for row in master_data["products"]
    }

    supplier_ids = {
        row["supplier_id"]
        for row in master_data["suppliers"]
    }

    store_ids = {
        row["store_id"]
        for row in master_data["stores"]
    }

    warehouse_ids = {
        row["warehouse_id"]
        for row in master_data["warehouses"]
    }

    purchase_order_ids = {
        row["purchase_order_id"]
        for row in datasets["purchase_orders"]
    }

    def check_unique(dataset_name, key):

        values = [
            row[key]
            for row in datasets[dataset_name]
        ]

        if len(values) != len(set(values)):

            errors.append(
                f"{dataset_name}: duplicate {key}"
            )

    # Primary key validation
    primary_keys = {
        "inventory": "inventory_id",
        "sales": "sales_id",
        "purchase_orders": "purchase_order_id",
        "purchase_order_lines": "purchase_order_line_id",
        "goods_receipts": "goods_receipt_id",
        "product_price_history": "price_history_id"
    }

    for dataset_name, key in primary_keys.items():

        check_unique(dataset_name, key)

    # Foreign key validation
    for row in datasets["inventory"]:

        if row["product_id"] not in product_ids:
            errors.append("Inventory: invalid product_id")
            break

        if row["store_id"] is not None:

            if row["store_id"] not in store_ids:
                errors.append("Inventory: invalid store_id")
                break

        if row["warehouse_id"] is not None:

            if row["warehouse_id"] not in warehouse_ids:
                errors.append("Inventory: invalid warehouse_id")
                break

    for row in datasets["sales"]:

        if row["product_id"] not in product_ids:
            errors.append("Sales: invalid product_id")
            break

        if row["store_id"] not in store_ids:
            errors.append("Sales: invalid store_id")
            break

    for row in datasets["purchase_orders"]:

        if row["supplier_id"] not in supplier_ids:
            errors.append("Purchase orders: invalid supplier_id")
            break

        if row["warehouse_id"] not in warehouse_ids:
            errors.append("Purchase orders: invalid warehouse_id")
            break

    for row in datasets["purchase_order_lines"]:

        if row["purchase_order_id"] not in purchase_order_ids:
            errors.append("Purchase order lines: invalid purchase_order_id")
            break

        if row["product_id"] not in product_ids:
            errors.append("Purchase order lines: invalid product_id")
            break

        if row["line_total"] != round(
            row["quantity_ordered"] * row["unit_cost"],
            2
        ):
            errors.append("Purchase order lines: invalid line_total")
            break

    for row in datasets["goods_receipts"]:

        if row["purchase_order_id"] not in purchase_order_ids:
            errors.append("Goods receipts: invalid purchase_order_id")
            break

        if row["warehouse_id"] not in warehouse_ids:
            errors.append("Goods receipts: invalid warehouse_id")
            break

    for row in datasets["product_price_history"]:

        if row["product_id"] not in product_ids:
            errors.append("Price history: invalid product_id")
            break

    # Quantity and price validation
    for dataset_name, rows in datasets.items():

        for row in rows:

            for key, value in row.items():

                if key.startswith("quantity_") and value is not None:

                    if value < 0:
                        errors.append(
                            f"{dataset_name}: negative {key}"
                        )
                        break

            if errors:
                break

        if errors:
            break

    if errors:

        raise ValueError(
            "Transactional data validation failed:\n"
            + "\n".join(errors)
        )

    return {
        "status": "PASS",
        "validation_message": (
            "All transactional validation checks passed."
        )
    }


# ---------------------------------------------------------
# MAIN GENERATION FUNCTION
# ---------------------------------------------------------

def generate_transactional_data(
    master_data,
    output_dir=OUTPUT_DIR,
    seed=RANDOM_SEED
):

    rng = random.Random(seed)

    lookups = prepare_master_lookups(
        master_data
    )

    output_dir = Path(output_dir)

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    print("Starting PharmaFlow transactional data generation...")

    datasets = {}

    datasets["inventory"] = generate_inventory(
        lookups,
        rng
    )

    datasets["sales"] = generate_sales(
        lookups,
        rng
    )

    datasets["purchase_orders"] = generate_purchase_orders(
        lookups,
        rng
    )

    datasets["purchase_order_lines"] = (
        generate_purchase_order_lines(
            datasets["purchase_orders"],
            lookups,
            rng
        )
    )

    datasets["goods_receipts"] = generate_goods_receipts(
        datasets["purchase_orders"],
        rng
    )

    datasets["product_price_history"] = (
        generate_product_price_history(
            lookups,
            rng
        )
    )

    print("\nValidating generated datasets...")

    validation_result = validate_transactional_data(
        datasets,
        master_data
    )

    print(validation_result)

    print("\nWriting CSV files...")

    file_metadata = []

    for dataset_name, records in datasets.items():

        expected_count = TARGET_COUNTS[dataset_name]

        if len(records) != expected_count:

            raise ValueError(
                f"{dataset_name}: expected {expected_count}, "
                f"generated {len(records)}"
            )

        file_path = (
            output_dir / dataset_name / f"{dataset_name}.csv"
        )

        metadata = write_csv(
            records,
            file_path
        )

        file_metadata.append(metadata)

        print(
            f"{dataset_name}: "
            f"{metadata['record_count']:,} records | "
            f"{metadata['file_size_bytes']:,} bytes"
        )

    print("\nTransactional data generation completed.")

    return {
        "datasets": datasets,
        "validation": validation_result,
        "file_metadata": file_metadata,
        "output_dir": str(output_dir)
    }