
# Databricks notebook source

# ---------------------------------------------------------
# 1. Get configuration from notebook parameters
# ---------------------------------------------------------

def get_or_create_widget(name, default_value, label):
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default_value, label)

    return dbutils.widgets.get(name)


storage_root = get_or_create_widget(
    "storage_root",
    "",
    "ADLS storage root"
).strip().rstrip("/")


# ---------------------------------------------------------
# 2. Validate configuration
# ---------------------------------------------------------

if not storage_root:
    raise ValueError(
        "storage_root is required. "
        "Provide the ADLS container root path."
    )

if not storage_root.startswith("abfss://"):
    raise ValueError(
        "Expected an ADLS Gen2 path starting with abfss://"
    )


# ---------------------------------------------------------
# 3. Construct storage paths
# ---------------------------------------------------------

bronze_base_path = f"{storage_root}/bronze"
silver_base_path = f"{storage_root}/silver"
gold_base_path = f"{storage_root}/gold"
quarantine_base_path = f"{storage_root}/quarantine"
metadata_base_path = f"{storage_root}/metadata"


storage_paths = {
    "bronze": bronze_base_path,
    "silver": silver_base_path,
    "gold": gold_base_path,
    "quarantine": quarantine_base_path,
    "metadata": metadata_base_path,
}


# ---------------------------------------------------------
# 4. Create required databases
# ---------------------------------------------------------

databases = [
    "silver",
    "quarantine",
    "metadata"
]

for database in databases:
    spark.sql(
        f"CREATE DATABASE IF NOT EXISTS {database}"
    )


# ---------------------------------------------------------
# 5. Create storage directories
# ---------------------------------------------------------

for folder, path in storage_paths.items():

    dbutils.fs.mkdirs(path)

    print(f"Prepared {folder}: {path}")


# ---------------------------------------------------------
# 6. Verify storage access
# ---------------------------------------------------------

try:
    dbutils.fs.ls(storage_root)

    print("ADLS storage access verified.")

except Exception as error:

    raise RuntimeError(
        "Unable to access ADLS storage. "
        "Check Databricks authentication and Azure RBAC permissions."
    ) from error


# ---------------------------------------------------------
# 7. Display configuration
# ---------------------------------------------------------

print("\nDatabricks setup completed.")

for folder, path in storage_paths.items():
    print(f"{folder.upper()}: {path}")

print("\nDatabases:")

for database in databases:
    print(f"- {database}")
