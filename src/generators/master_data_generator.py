
"""
PharmaFlow enterprise synthetic master-data generator.

Generates:
- suppliers.csv
- warehouses.csv
- stores.csv
- products.csv

All records are synthetic.
"""

import csv
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from config import (
    RANDOM_SEED,
    RECORD_COUNTS,
    LOCAL_OUTPUT_ROOT,
    PRODUCT_CATEGORIES,
    PRODUCT_MANUFACTURERS,
    INDIAN_CITIES,
    SUPPLIER_PREFIXES,
    SUPPLIER_SUFFIXES,
)

random.seed(RANDOM_SEED)

RUN_TIMESTAMP = datetime.now(timezone.utc).replace(microsecond=0)


def random_date(start_year=2018, end_year=2026):
    """Generate a reproducible date within a historical range."""
    start = date(start_year, 1, 1)
    end = date(end_year, 12, 31)
    days = (end - start).days
    return start + timedelta(days=random.randint(0, days))


def write_csv(dataset_name, records):
    """Write records to a CSV file and return its path."""
    output_dir = LOCAL_OUTPUT_ROOT / dataset_name
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / f"{dataset_name}.csv"

    if not records:
        raise ValueError(f"No records supplied for {dataset_name}")

    with output_file.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(records[0].keys())
        )
        writer.writeheader()
        writer.writerows(records)

    print(
        f"Generated {len(records):,} records: "
        f"{output_file}"
    )

    return output_file


def generate_suppliers():
    suppliers = []

    for i in range(1, RECORD_COUNTS["suppliers"] + 1):
        city, state = random.choice(INDIAN_CITIES)

        supplier_name = (
            f"{random.choice(SUPPLIER_PREFIXES)} "
            f"{random.choice(SUPPLIER_SUFFIXES)} "
            f"{i:04d}"
        )

        suppliers.append({
            "supplier_id": f"SUP{i:06d}",
            "supplier_name": supplier_name,
            "supplier_type": random.choice([
                "MANUFACTURER", "DISTRIBUTOR", "WHOLESALER"
            ]),
            "city": city,
            "state": state,
            "country": "India",
            "contact_email": f"supplier{i:04d}@example.invalid",
            "supplier_status": random.choices(
                ["ACTIVE", "INACTIVE", "ON_HOLD"],
                weights=[90, 7, 3]
            )[0],
            "onboarding_date": random_date().isoformat(),
            "created_at": RUN_TIMESTAMP.isoformat(),
            "source_system": "vendor_erp",
        })

    write_csv("suppliers", suppliers)
    return suppliers


def generate_warehouses():
    warehouses = []

    for i in range(1, RECORD_COUNTS["warehouses"] + 1):
        city, state = INDIAN_CITIES[(i - 1) % len(INDIAN_CITIES)]

        warehouses.append({
            "warehouse_id": f"WH{i:04d}",
            "warehouse_name": f"PharmaFlow Warehouse {i:02d}",
            "city": city,
            "state": state,
            "country": "India",
            "warehouse_type": random.choice([
                "REGIONAL", "DISTRIBUTION", "FULFILLMENT"
            ]),
            "capacity_units": random.randint(50_000, 250_000),
            "warehouse_status": random.choices(
                ["ACTIVE", "INACTIVE"],
                weights=[95, 5]
            )[0],
            "created_at": RUN_TIMESTAMP.isoformat(),
            "source_system": "warehouse_management",
        })

    write_csv("warehouses", warehouses)
    return warehouses


def generate_stores(warehouses):
    stores = []

    for i in range(1, RECORD_COUNTS["stores"] + 1):
        city, state = INDIAN_CITIES[(i - 1) % len(INDIAN_CITIES)]
        warehouse = random.choice(warehouses)

        stores.append({
            "store_id": f"STR{i:05d}",
            "store_name": f"PharmaFlow Pharmacy {i:04d}",
            "city": city,
            "state": state,
            "country": "India",
            "warehouse_id": warehouse["warehouse_id"],
            "store_type": random.choice([
                "RETAIL", "EXPRESS", "HOSPITAL_OUTLET"
            ]),
            "opening_date": random_date(2019, 2025).isoformat(),
            "store_status": random.choices(
                ["ACTIVE", "INACTIVE", "TEMPORARILY_CLOSED"],
                weights=[92, 5, 3]
            )[0],
            "created_at": RUN_TIMESTAMP.isoformat(),
            "source_system": "store_management",
        })

    write_csv("stores", stores)
    return stores


def generate_products(suppliers):
    products = []

    for i in range(1, RECORD_COUNTS["products"] + 1):
        category = random.choice(PRODUCT_CATEGORIES)
        supplier = random.choice(suppliers)

        unit_cost = round(random.uniform(8, 2500), 2)

        # Simulate a retail price with a positive markup.
        markup = random.uniform(1.08, 1.65)
        list_price = round(unit_cost * markup, 2)

        prescription_required = (
            category == "Prescription"
            and random.random() < 0.85
        )

        products.append({
            "product_id": f"PRD{i:07d}",
            "sku": f"PHM-{i:08d}",
            "barcode": f"890{random.randint(1000000000, 9999999999)}",
            "product_name": f"{category} Product {i:05d}",
            "category": category,
            "manufacturer": random.choice(PRODUCT_MANUFACTURERS),
            "supplier_id": supplier["supplier_id"],
            "unit_cost": unit_cost,
            "list_price": list_price,
            "currency": "INR",
            "prescription_required": prescription_required,
            "product_status": random.choices(
                ["ACTIVE", "DISCONTINUED", "INACTIVE"],
                weights=[93, 4, 3]
            )[0],
            "effective_from": random_date(2020, 2026).isoformat(),
            "created_at": RUN_TIMESTAMP.isoformat(),
            "source_system": "vendor_erp",
        })

    write_csv("products", products)
    return products


def generate_all_master_data():
    print("=" * 60)
    print("PHARMAFLOW - MASTER DATA GENERATION")
    print("=" * 60)

    suppliers = generate_suppliers()
    warehouses = generate_warehouses()
    stores = generate_stores(warehouses)
    products = generate_products(suppliers)

    print("\nMASTER DATA GENERATION COMPLETED")
    print("Suppliers:", len(suppliers))
    print("Warehouses:", len(warehouses))
    print("Stores:", len(stores))
    print("Products:", len(products))

    return {
        "suppliers": suppliers,
        "warehouses": warehouses,
        "stores": stores,
        "products": products,
    }


if __name__ == "__main__":
    generate_all_master_data()
