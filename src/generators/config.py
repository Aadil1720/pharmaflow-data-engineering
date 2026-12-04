
"""Central configuration for PharmaFlow synthetic data generation."""

from pathlib import Path

PROJECT_NAME = "PharmaFlow"
ENVIRONMENT = "dev"

# Reproducibility: same seed produces the same generated data.
RANDOM_SEED = 42

# Initial enterprise development volumes.
RECORD_COUNTS = {
    "products": 10_000,
    "suppliers": 500,
    "stores": 100,
    "warehouses": 10,
}

# All generated files are written here initially.
LOCAL_OUTPUT_ROOT = Path("/tmp/pharmaflow/day02")

# ADLS Gen2 landing location.
STORAGE_ACCOUNT = "stpharmaflowdev276499"
LANDING_ROOT = (
    f"abfss://landing@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
)

# Synthetic business reference values.
PRODUCT_CATEGORIES = [
    "OTC", "Prescription", "Vitamins",
    "Personal Care", "Medical Devices",
    "First Aid", "Baby Care", "Wellness"
]

PRODUCT_MANUFACTURERS = [
    "NorthStar Pharma", "Crescent Healthcare",
    "MedNova Laboratories", "Apex Therapeutics",
    "Everwell Medical", "Summit Life Sciences"
]

PAYMENT_METHODS = [
    "CASH", "CARD", "UPI", "WALLET"
]

INDIAN_CITIES = [
    ("Delhi", "Delhi"),
    ("Noida", "Uttar Pradesh"),
    ("Greater Noida", "Uttar Pradesh"),
    ("Lucknow", "Uttar Pradesh"),
    ("Jaipur", "Rajasthan"),
    ("Mumbai", "Maharashtra"),
    ("Pune", "Maharashtra"),
    ("Bengaluru", "Karnataka"),
    ("Hyderabad", "Telangana"),
    ("Chennai", "Tamil Nadu"),
    ("Kolkata", "West Bengal"),
    ("Ahmedabad", "Gujarat"),
    ("Bhopal", "Madhya Pradesh"),
    ("Chandigarh", "Chandigarh"),
]

SUPPLIER_PREFIXES = [
    "Aster", "Cure", "Prime", "Global", "Nova",
    "Med", "Health", "Sterling", "United", "Summit"
]

SUPPLIER_SUFFIXES = [
    "Pharmaceuticals", "Healthcare",
    "Distributors", "Medical Supplies",
    "Life Sciences", "Pharma"
]
