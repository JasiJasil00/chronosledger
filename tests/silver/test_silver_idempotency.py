
import pytest

from processing.merge_utils import deduplicate_records


# ---------------------------------------------------------
# 1. Test duplicate records using natural keys
# ---------------------------------------------------------

def test_deduplicate_orders():
    records = [
        {
            "order_id": "order_001",
            "customer_id": "customer_001",
            "order_status": "delivered"
        },
        {
            "order_id": "order_001",
            "customer_id": "customer_001",
            "order_status": "delivered"
        },
        {
            "order_id": "order_002",
            "customer_id": "customer_002",
            "order_status": "processing"
        }
    ]

    unique_records, duplicate_count = deduplicate_records(
        "orders",
        records
    )

    assert len(unique_records) == 2
    assert duplicate_count == 1


# ---------------------------------------------------------
# 2. Test composite natural keys
# ---------------------------------------------------------

def test_deduplicate_order_items():
    records = [
        {
            "order_id": "order_001",
            "order_item_id": 1,
            "product_id": "product_001",
            "seller_id": "seller_001",
            "price": 100.0,
            "freight_value": 10.0
        },
        {
            "order_id": "order_001",
            "order_item_id": 1,
            "product_id": "product_001",
            "seller_id": "seller_001",
            "price": 100.0,
            "freight_value": 10.0
        },
        {
            "order_id": "order_001",
            "order_item_id": 2,
            "product_id": "product_002",
            "seller_id": "seller_001",
            "price": 200.0,
            "freight_value": 20.0
        }
    ]

    unique_records, duplicate_count = deduplicate_records(
        "order_items",
        records
    )

    assert len(unique_records) == 2
    assert duplicate_count == 1


# ---------------------------------------------------------
# 3. Test conflicting records with the same natural key
# ---------------------------------------------------------

def test_conflicting_duplicate_records():
    records = [
        {
            "order_id": "order_001",
            "customer_id": "customer_001",
            "order_status": "delivered"
        },
        {
            "order_id": "order_001",
            "customer_id": "customer_001",
            "order_status": "cancelled"
        }
    ]

    with pytest.raises(ValueError):
        deduplicate_records("orders", records)


# ---------------------------------------------------------
# 4. Test Delta MERGE idempotency
# ---------------------------------------------------------


@pytest.fixture(scope="session")
def spark():

    pytest.importorskip("pyspark")
    pytest.importorskip("delta")

    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip

    try:
        builder = (
            SparkSession.builder
            .master("local[2]")
            .appName("ChronosLedger-Idempotency-Test")
            .config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension"
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )

        session = configure_spark_with_delta_pip(
            builder
        ).getOrCreate()

    except Exception as error:
        pytest.skip(
            f"Could not initialize Spark with Delta Lake: {error}"
        )

    yield session

    session.stop()



def test_delta_merge_replay_does_not_inflate_rows(
    spark,
    tmp_path
):

    from processing.bronze_to_silver import merge_into_delta

    from pyspark.sql.types import (
        StructType,
        StructField,
        StringType,
        DoubleType
    )

    table_path = str(tmp_path / "silver_orders")

    schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("paid_total", DoubleType(), True)
    ])

    records = [
        ("order_001", "customer_001", 150.0),
        ("order_002", "customer_002", 200.0)
    ]

    incoming_df = spark.createDataFrame(
        records,
        schema=schema
    )

    # First processing attempt.
    merge_into_delta(
        spark=spark,
        dataframe=incoming_df,
        table_path=table_path,
        natural_key=["order_id"],
        database="test_silver",
        table_name="orders"
    )

    first_result = spark.read.format("delta").load(
        table_path
    )

    first_count = first_result.count()

    first_total = first_result.agg(
        {"paid_total": "sum"}
    ).first()[0]

    # Replay the exact same input.
    merge_into_delta(
        spark=spark,
        dataframe=incoming_df,
        table_path=table_path,
        natural_key=["order_id"],
        database="test_silver",
        table_name="orders"
    )

    second_result = spark.read.format("delta").load(
        table_path
    )

    second_count = second_result.count()

    second_total = second_result.agg(
        {"paid_total": "sum"}
    ).first()[0]

    # Replay must not inflate row counts or totals.
    assert first_count == 2
    assert second_count == first_count

    assert first_total == 350.0
    assert second_total == first_total
