
# Databricks notebook source

import json
import os
import posixpath
import sys


# ---------------------------------------------------------
# 1. Make the project processing module importable
# ---------------------------------------------------------

current_directory = os.getcwd()

possible_project_roots = [
    current_directory,
    os.path.abspath(os.path.join(current_directory, ".."))
]

project_root = None

for candidate in possible_project_roots:

    if os.path.isdir(
        os.path.join(candidate, "processing")
    ):
        project_root = candidate
        break

if project_root is None:
    raise RuntimeError(
        "Could not locate the processing directory. "
        "Make sure the project is available in Databricks."
    )

if project_root not in sys.path:
    sys.path.insert(0, project_root)


# Import our actual processing function.
from processing.bronze_to_silver import process_bronze_batch


# ---------------------------------------------------------
# 2. Read job parameters
# ---------------------------------------------------------

def get_or_create_widget(name, default_value, label):
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default_value, label)

    return dbutils.widgets.get(name)


batch_id = get_or_create_widget(
    "batch_id",
    "",
    "Batch ID"
).strip()

bronze_batch_path = get_or_create_widget(
    "bronze_batch_path",
    "",
    "Bronze batch directory"
).strip().rstrip("/")

manifest_path = get_or_create_widget(
    "manifest_path",
    "",
    "Manifest path"
).strip()

silver_base_path = get_or_create_widget(
    "silver_base_path",
    "",
    "Silver storage path"
).strip().rstrip("/")

quarantine_base_path = get_or_create_widget(
    "quarantine_base_path",
    "",
    "Quarantine storage path"
).strip().rstrip("/")

metadata_base_path = get_or_create_widget(
    "metadata_base_path",
    "",
    "Metadata storage path"
).strip().rstrip("/")


# ---------------------------------------------------------
# 3. Validate parameters
# ---------------------------------------------------------

required_parameters = {
    "batch_id": batch_id,
    "bronze_batch_path": bronze_batch_path,
    "silver_base_path": silver_base_path,
    "quarantine_base_path": quarantine_base_path,
    "metadata_base_path": metadata_base_path
}

missing_parameters = [
    name
    for name, value in required_parameters.items()
    if not value
]

if missing_parameters:
    raise ValueError(
        f"Missing required parameters: {missing_parameters}"
    )

if not manifest_path:
    manifest_path = (
        f"{bronze_batch_path}/manifest.json"
    )


# ---------------------------------------------------------
# 4. Read the batch manifest
# ---------------------------------------------------------

manifest_content = dbutils.fs.head(
    manifest_path,
    1024 * 1024
)

manifest = json.loads(manifest_content)

manifest_batch_id = manifest.get("batch_id")

if manifest_batch_id != batch_id:
    raise ValueError(
        f"Batch ID mismatch. "
        f"Job received {batch_id}, "
        f"but manifest contains {manifest_batch_id}."
    )

expected_files = manifest.get("expected_files")

if not isinstance(expected_files, list):
    raise ValueError(
        "Manifest must contain an expected_files list."
    )

if not expected_files:
    raise ValueError(
        "Manifest does not contain any expected files."
    )

attempt_id = manifest.get("attempt_id", "unknown")

print(f"Starting batch: {batch_id}")
print(f"Attempt ID: {attempt_id}")
print(f"Expected files: {expected_files}")


# ---------------------------------------------------------
# 5. Map CSV filenames to table names
# ---------------------------------------------------------

filename_to_table = {
    "orders.csv": "orders",
    "olist_orders_dataset.csv": "orders",

    "order_items.csv": "order_items",
    "olist_order_items_dataset.csv": "order_items",

    "payments.csv": "payments",
    "olist_order_payments_dataset.csv": "payments",

    "customers.csv": "customers",
    "olist_customers_dataset.csv": "customers"
}


# ---------------------------------------------------------
# 6. Resolve the expected files
# ---------------------------------------------------------

files_to_process = []

for filename in expected_files:

    # The manifest normally contains filenames.
    # This also supports paths relative to the batch directory.
    file_path = posixpath.join(
        bronze_batch_path,
        filename
    )

    file_name = posixpath.basename(filename)

    table_name = filename_to_table.get(file_name)

    if table_name is None:
        raise ValueError(
            f"Unrecognized CSV file in manifest: {filename}"
        )

    files_to_process.append({
        "table_name": table_name,
        "file_path": file_path
    })


# ---------------------------------------------------------
# 7. Process orders before dependent tables
# ---------------------------------------------------------

processing_order = {
    "orders": 0,
    "order_items": 1,
    "payments": 2,
    "customers": 3
}

files_to_process.sort(
    key=lambda item: processing_order[item["table_name"]]
)


# ---------------------------------------------------------
# 8. Execute Bronze-to-Silver processing
# ---------------------------------------------------------

processing_summaries = []

for file_info in files_to_process:

    table_name = file_info["table_name"]
    bronze_file_path = file_info["file_path"]

    print("\n-----------------------------------")
    print(f"Processing table: {table_name}")
    print(f"Source: {bronze_file_path}")
    print("-----------------------------------")

    # Confirm that the file exists.
    parent_directory = posixpath.dirname(
        bronze_file_path
    )

    file_name = posixpath.basename(
        bronze_file_path
    )

    existing_files = {
        item.name.rstrip("/")
        for item in dbutils.fs.ls(parent_directory)
    }

    if file_name not in existing_files:
        raise FileNotFoundError(
            f"Expected file not found: {bronze_file_path}"
        )

    # Call the processing logic implemented in
    # processing/bronze_to_silver.py.
    summary = process_bronze_batch(
        spark=spark,
        table_name=table_name,
        bronze_file_path=bronze_file_path,
        batch_id=batch_id,
        silver_base_path=silver_base_path,
        quarantine_base_path=quarantine_base_path,
        metadata_base_path=metadata_base_path
    )

    processing_summaries.append(summary)

    print(f"Completed {table_name}: {summary}")


# ---------------------------------------------------------
# 9. Display final batch summary
# ---------------------------------------------------------

print("\n===================================")
print(f"BATCH {batch_id} PROCESSING SUMMARY")
print("===================================")

for summary in processing_summaries:

    print(
        f"\nTable: {summary['table_name']}"
    )

    print(
        f"Rows read: {summary['rows_read']}"
    )

    print(
        f"Valid rows: {summary['valid_rows']}"
    )

    print(
        f"Invalid rows: {summary['invalid_rows']}"
    )

    print(
        f"Duplicate rows: {summary['duplicate_rows']}"
    )

    print(
        f"Inserted rows: {summary['inserted_rows']}"
    )

    print(
        f"Updated rows: {summary['updated_rows']}"
    )

    print(
        f"Affected orders: {summary['affected_order_count']}"
    )

    print(
        f"Duration: {summary['processing_duration_seconds']} seconds"
    )


print("\nAll expected files processed successfully.")

# Return the summaries to the Databricks job caller.
dbutils.notebook.exit(
    json.dumps(processing_summaries, default=str)
)
