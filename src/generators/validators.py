
"""Quality checks for PharmaFlow synthetic master data."""


def validate_unique_keys(records, key, dataset_name):
    values = [record[key] for record in records]

    duplicates = len(values) - len(set(values))

    result = {
        "dataset": dataset_name,
        "check": f"unique_{key}",
        "passed": duplicates == 0,
        "duplicate_count": duplicates,
    }

    print(result)
    return result


def validate_not_null(records, required_columns, dataset_name):
    invalid_count = 0

    for record in records:
        if any(
            record.get(column) is None
            or str(record.get(column)).strip() == ""
            for column in required_columns
        ):
            invalid_count += 1

    result = {
        "dataset": dataset_name,
        "check": "not_null",
        "passed": invalid_count == 0,
        "invalid_record_count": invalid_count,
    }

    print(result)
    return result


def validate_foreign_key(
    child_records,
    foreign_key,
    parent_records,
    parent_key,
    dataset_name,
):
    valid_parent_keys = {
        record[parent_key] for record in parent_records
    }

    invalid_count = sum(
        1
        for record in child_records
        if record[foreign_key] not in valid_parent_keys
    )

    result = {
        "dataset": dataset_name,
        "check": f"foreign_key_{foreign_key}",
        "passed": invalid_count == 0,
        "invalid_reference_count": invalid_count,
    }

    print(result)
    return result


def validate_positive_values(records, columns, dataset_name):
    invalid_count = sum(
        1
        for record in records
        if any(float(record[column]) <= 0 for column in columns)
    )

    result = {
        "dataset": dataset_name,
        "check": "positive_values",
        "passed": invalid_count == 0,
        "invalid_record_count": invalid_count,
    }

    print(result)
    return result


def validate_master_data(data):
    results = []

    suppliers = data["suppliers"]
    warehouses = data["warehouses"]
    stores = data["stores"]
    products = data["products"]

    results.append(
        validate_unique_keys(suppliers, "supplier_id", "suppliers")
    )
    results.append(
        validate_unique_keys(warehouses, "warehouse_id", "warehouses")
    )
    results.append(
        validate_unique_keys(stores, "store_id", "stores")
    )
    results.append(
        validate_unique_keys(products, "product_id", "products")
    )

    results.append(
        validate_not_null(
            products,
            ["product_id", "product_name", "supplier_id", "category"],
            "products",
        )
    )

    results.append(
        validate_foreign_key(
            products,
            "supplier_id",
            suppliers,
            "supplier_id",
            "products",
        )
    )

    results.append(
        validate_foreign_key(
            stores,
            "warehouse_id",
            warehouses,
            "warehouse_id",
            "stores",
        )
    )

    results.append(
        validate_positive_values(
            products,
            ["unit_cost", "list_price"],
            "products",
        )
    )

    # Retail price must be greater than or equal to unit cost.
    invalid_prices = sum(
        1 for p in products
        if float(p["list_price"]) < float(p["unit_cost"])
    )

    results.append({
        "dataset": "products",
        "check": "list_price_gte_unit_cost",
        "passed": invalid_prices == 0,
        "invalid_record_count": invalid_prices,
    })

    failed = [r for r in results if not r["passed"]]

    print("\nVALIDATION SUMMARY")
    print(f"Checks: {len(results)}")
    print(f"Passed: {len(results) - len(failed)}")
    print(f"Failed: {len(failed)}")

    if failed:
        raise ValueError(
            f"Master data validation failed: {failed}"
        )

    return results
