
import json
import hashlib
import logging
import time

from datetime import datetime, timezone

from delta.tables import DeltaTable

from pyspark.sql import functions as F
from pyspark.sql import types as T

from processing.schemas import get_table_spec
from processing.validation import validate_row
from processing.merge_utils import deduplicate_records


logger = logging.getLogger(__name__)


SPARK_TYPES = {
    "string": T.StringType(),
    "integer": T.IntegerType(),
    "float": T.DoubleType(),
    "timestamp": T.TimestampType(),
}


def get_spark_schema(table_name):
    spec = get_table_spec(table_name)

    fields = []

    for column_name, column_spec in spec.columns.items():
        fields.append(
            T.StructField(
                column_name,
                SPARK_TYPES[column_spec.data_type],
                nullable=not column_spec.required
            )
        )

    fields.extend([
        T.StructField("purchase_year", T.IntegerType(), True),
        T.StructField("purchase_month", T.IntegerType(), True),
        T.StructField("batch_id", T.StringType(), True),
        T.StructField("source_file", T.StringType(), True),
        T.StructField("processing_timestamp", T.TimestampType(), True),
    ])

    return T.StructType(fields)


def build_path(base_path, folder):
    return f"{base_path.rstrip('/')}/{folder}"


def register_delta_table(spark, database, table_name, path):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")

    escaped_path = path.replace("'", "''")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {database}.{table_name}
        USING DELTA
        LOCATION '{escaped_path}'
        """
    )


# ---------------------------------------------------------
# 4. Merge incoming records into an existing Delta table.
# ---------------------------------------------------------

def merge_into_delta(
    spark,
    dataframe,
    table_path,
    natural_key,
    database,
    table_name,
    partition_columns=None
):

    if dataframe.rdd.isEmpty():
        return {"inserted": 0, "updated": 0}

    # First run: create the Delta table.
    if not DeltaTable.isDeltaTable(spark, table_path):

        writer = (
            dataframe.write
            .format("delta")
            .mode("overwrite")
        )

        if partition_columns:
            writer = writer.partitionBy(*partition_columns)

        writer.save(table_path)

        register_delta_table(
            spark, database, table_name, table_path
        )

        return {
            "inserted": dataframe.count(),
            "updated": 0
        }

    # Subsequent runs: perform an upsert.
    delta_table = DeltaTable.forPath(spark, table_path)

    merge_condition = " AND ".join(
        [
            f"target.`{column}` = source.`{column}`"
            for column in natural_key
        ]
    )

    (
        delta_table.alias("target")
        .merge(
            dataframe.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Read actual metrics from the latest Delta operation.
    metrics = {"inserted": 0, "updated": 0}

    try:
        operation_metrics = (
            delta_table.history(1)
            .select("operationMetrics")
            .first()["operationMetrics"]
        )

        metrics["inserted"] = int(
            operation_metrics.get("numTargetRowsInserted", 0)
        )

        metrics["updated"] = int(
            operation_metrics.get("numTargetRowsUpdated", 0)
        )

    except Exception:
        logger.warning("Could not retrieve Delta merge metrics")

    return metrics


# ---------------------------------------------------------
# 5. Write invalid records into Quarantine.
# ---------------------------------------------------------

def write_quarantine(
    spark,
    invalid_records,
    table_name,
    batch_id,
    quarantine_base_path
):

    if not invalid_records:
        return 0

    quarantine_rows = []

    processing_time = datetime.now(timezone.utc).replace(
        tzinfo=None
    )

    for original_record, errors, source_file in invalid_records:

        original_json = json.dumps(
            original_record,
            default=str,
            sort_keys=True
        )

        error_reason = "; ".join(errors)

        # Stable ID prevents duplicate quarantine records
        # during retries of the same source record.
        identity = (
            f"{batch_id}|{source_file}|"
            f"{original_json}|{error_reason}"
        )

        quarantine_id = hashlib.sha256(
            identity.encode("utf-8")
        ).hexdigest()

        quarantine_rows.append({
            "quarantine_id": quarantine_id,
            "original_record": original_json,
            "error_reason": error_reason,
            "source_file": source_file,
            "batch_id": batch_id,
            "processing_timestamp": processing_time
        })

    quarantine_schema = T.StructType([
        T.StructField("quarantine_id", T.StringType(), False),
        T.StructField("original_record", T.StringType(), True),
        T.StructField("error_reason", T.StringType(), True),
        T.StructField("source_file", T.StringType(), True),
        T.StructField("batch_id", T.StringType(), True),
        T.StructField(
            "processing_timestamp", T.TimestampType(), True
        ),
    ])

    quarantine_df = spark.createDataFrame(
        quarantine_rows,
        schema=quarantine_schema
    )

    quarantine_path = build_path(
        quarantine_base_path, table_name
    )

    merge_into_delta(
        spark=spark,
        dataframe=quarantine_df,
        table_path=quarantine_path,
        natural_key=["quarantine_id"],
        database="quarantine",
        table_name=table_name
    )

    return len(quarantine_rows)


# ---------------------------------------------------------
# 6. Add purchase_year and purchase_month.
# ---------------------------------------------------------

def attach_purchase_partition(
    spark,
    dataframe,
    table_name,
    orders_path
):

    # Orders already contain their purchase timestamp.
    if table_name == "orders":

        return (
            dataframe
            .withColumn(
                "purchase_year",
                F.year("order_purchase_timestamp")
            )
            .withColumn(
                "purchase_month",
                F.month("order_purchase_timestamp")
            )
        )

    # If the orders table does not exist yet, dates are unknown.
    if not DeltaTable.isDeltaTable(spark, orders_path):

        return (
            dataframe
            .withColumn("purchase_year", F.lit(0))
            .withColumn("purchase_month", F.lit(0))
        )

    orders_df = (
        spark.read.format("delta")
        .load(orders_path)
    )

    # Items and payments are linked through order_id.
    if table_name in ("order_items", "payments"):

        lookup = orders_df.select(
            "order_id",
            "order_purchase_timestamp"
        )

        result = dataframe.join(
            lookup,
            on="order_id",
            how="left"
        )

    # Customers are linked through customer_id.
    else:

        lookup = (
            orders_df
            .groupBy("customer_id")
            .agg(
                F.min("order_purchase_timestamp")
                .alias("order_purchase_timestamp")
            )
        )

        result = dataframe.join(
            lookup,
            on="customer_id",
            how="left"
        )

    # Unknown or orphan records receive partition (0, 0).
    return (
        result
        .withColumn(
            "purchase_year",
            F.coalesce(
                F.year("order_purchase_timestamp"),
                F.lit(0)
            )
        )
        .withColumn(
            "purchase_month",
            F.coalesce(
                F.month("order_purchase_timestamp"),
                F.lit(0)
            )
        )
        .drop("order_purchase_timestamp")
    )


# ---------------------------------------------------------
# 7. Correct partitions of existing related records
#    when new or updated orders arrive.
# ---------------------------------------------------------

def refresh_related_partitions(
    spark,
    silver_base_path,
    orders_path
):

    related_tables = {
        "order_items": ("order_id", "order_id, order_item_id"),
        "payments": ("order_id", "order_id, payment_sequential"),
        "customers": ("customer_id", "customer_id"),
    }

    for table_name, (_, _) in related_tables.items():

        table_path = build_path(
            silver_base_path, table_name
        )

        if not DeltaTable.isDeltaTable(spark, table_path):
            continue

        current_df = (
            spark.read.format("delta")
            .load(table_path)
        )

        refreshed_df = attach_purchase_partition(
            spark,
            current_df,
            table_name,
            orders_path
        )

        natural_key = get_table_spec(
            table_name
        ).natural_key

        merge_into_delta(
            spark=spark,
            dataframe=refreshed_df,
            table_path=table_path,
            natural_key=list(natural_key),
            database="silver",
            table_name=table_name,
            partition_columns=[
                "purchase_year",
                "purchase_month"
            ]
        )


# ---------------------------------------------------------
# 8. Identify affected order IDs for Member 4.
# ---------------------------------------------------------

def get_affected_orders(
    spark,
    table_name,
    valid_df,
    orders_path
):

    if table_name in ("orders", "order_items", "payments"):

        return (
            valid_df
            .select("order_id")
            .where(F.col("order_id").isNotNull())
            .distinct()
        )

    # Customer updates can affect orders belonging to
    # the corresponding customer_id.
    if not DeltaTable.isDeltaTable(spark, orders_path):

        return spark.createDataFrame(
            [],
            T.StructType([
                T.StructField("order_id", T.StringType(), True)
            ])
        )

    orders_df = (
        spark.read.format("delta")
        .load(orders_path)
    )

    return (
        orders_df
        .join(
            valid_df.select("customer_id").distinct(),
            on="customer_id",
            how="inner"
        )
        .select("order_id")
        .distinct()
    )


# ---------------------------------------------------------
# 9. Persist affected order IDs for Member 4.
# ---------------------------------------------------------

def save_affected_orders(
    spark,
    affected_orders,
    table_name,
    batch_id,
    source_file,
    metadata_base_path
):

    processing_time = datetime.now(timezone.utc).replace(
        tzinfo=None
    )

    metadata_df = (
        affected_orders
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("table_name", F.lit(table_name))
        .withColumn("source_file", F.lit(source_file))
        .withColumn(
            "processing_status",
            F.lit("SILVER_SUCCEEDED")
        )
        .withColumn(
            "processing_timestamp",
            F.lit(processing_time).cast("timestamp")
        )
    )

    metadata_path = build_path(
        metadata_base_path, "affected_orders"
    )

    merge_into_delta(
        spark=spark,
        dataframe=metadata_df,
        table_path=metadata_path,
        natural_key=[
            "batch_id",
            "table_name",
            "order_id",
            "source_file"
        ],
        database="metadata",
        table_name="affected_orders"
    )

    return metadata_df.count()


# ---------------------------------------------------------
# 10. Main processing function.
# ---------------------------------------------------------

def process_bronze_batch(
    spark,
    table_name,
    bronze_file_path,
    batch_id,
    silver_base_path,
    quarantine_base_path,
    metadata_base_path
):

    start_time = time.time()

    # Validate the table name and obtain its configuration.
    spec = get_table_spec(table_name)

    logger.info(
        "Starting batch %s for table %s",
        batch_id,
        table_name
    )

    # Read every CSV column as a string.
    # Conversion is handled separately by validate_row.
    raw_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(bronze_file_path)
        .withColumn("_source_file", F.input_file_name())
    )

    rows_read = 0
    valid_records = []
    invalid_records = []

    # Process rows individually using our existing validator.
    for spark_row in raw_df.toLocalIterator():

        rows_read += 1

        original_record = spark_row.asDict(recursive=True)

        source_file = original_record.pop(
            "_source_file", bronze_file_path
        )

        corrupt_record = original_record.pop(
            "_corrupt_record", None
        )

        cleaned_record, errors = validate_row(
            table_name,
            original_record
        )

        if corrupt_record is not None:
            errors.append("Malformed CSV record")

        if errors:

            invalid_records.append((
                original_record,
                errors,
                source_file
            ))

        else:

            valid_records.append(cleaned_record)

    # Store invalid rows.
    invalid_count = write_quarantine(
        spark,
        invalid_records,
        table_name,
        batch_id,
        quarantine_base_path
    )

    # Remove duplicates using our existing helper.
    unique_records, duplicate_count = deduplicate_records(
        table_name,
        valid_records
    )

    # Current processing timestamp.
    processing_time = datetime.now(timezone.utc).replace(
        tzinfo=None
    )

    # Attach batch and source information.
    for record in unique_records:

        record["batch_id"] = batch_id
        record["source_file"] = bronze_file_path
        record["processing_timestamp"] = processing_time
        record["purchase_year"] = None
        record["purchase_month"] = None

    # Create a Spark DataFrame using an explicit schema.
    spark_schema = get_spark_schema(table_name)

    valid_df = spark.createDataFrame(
        unique_records,
        schema=spark_schema
    )

    # Attach purchase-date partitions.
    orders_path = build_path(
        silver_base_path, "orders"
    )

    valid_df = attach_purchase_partition(
        spark,
        valid_df,
        table_name,
        orders_path
    )

    # Merge into Silver.
    silver_path = build_path(
        silver_base_path, table_name
    )

    merge_metrics = merge_into_delta(
        spark=spark,
        dataframe=valid_df,
        table_path=silver_path,
        natural_key=list(spec.natural_key),
        database="silver",
        table_name=table_name,
        partition_columns=[
            "purchase_year",
            "purchase_month"
        ]
    )

    # If orders arrived, update partitions of previously
    # unmatched items, payments and customers.
    if table_name == "orders":

        refresh_related_partitions(
            spark,
            silver_base_path,
            orders_path
        )

    # Identify order IDs affected by this table's changes.
    affected_orders = get_affected_orders(
        spark,
        table_name,
        valid_df,
        orders_path
    )

    # Persist metadata for Member 4.
    affected_count = save_affected_orders(
        spark,
        affected_orders,
        table_name,
        batch_id,
        bronze_file_path,
        metadata_base_path
    )

    duration = round(time.time() - start_time, 2)

    summary = {
        "batch_id": batch_id,
        "table_name": table_name,
        "rows_read": rows_read,
        "valid_rows": len(valid_records),
        "invalid_rows": invalid_count,
        "duplicate_rows": duplicate_count,
        "inserted_rows": merge_metrics["inserted"],
        "updated_rows": merge_metrics["updated"],
        "affected_order_count": affected_count,
        "processing_duration_seconds": duration,
        "processing_status": "SILVER_SUCCEEDED"
    }

    logger.info("Processing summary: %s", summary)

    return summary
