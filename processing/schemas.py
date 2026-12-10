from dataclasses import dataclass
from typing import Dict, Tuple


@dataclass(frozen=True)
class ColumnSpec:
    data_type: str
    required: bool = True


@dataclass(frozen=True)
class TableSpec:
    columns: Dict[str, ColumnSpec]
    natural_key: Tuple[str, ...]


TABLE_SCHEMAS = {
    "orders": TableSpec(
        columns={
            "order_id": ColumnSpec("string"),
            "customer_id": ColumnSpec("string"),
            "order_status": ColumnSpec("string"),
            "order_purchase_timestamp": ColumnSpec("timestamp"),
            "order_approved_at": ColumnSpec("timestamp", required=False),
            "order_delivered_customer_date": ColumnSpec(
                "timestamp", required=False
            ),
            "order_estimated_delivery_date": ColumnSpec(
                "timestamp", required=False
            ),
        },
        natural_key=("order_id",),
    ),

    "order_items": TableSpec(
        columns={
            "order_id": ColumnSpec("string"),
            "order_item_id": ColumnSpec("integer"),
            "product_id": ColumnSpec("string"),
            "seller_id": ColumnSpec("string"),
            "price": ColumnSpec("float"),
            "freight_value": ColumnSpec("float"),
        },
        natural_key=("order_id", "order_item_id"),
    ),

    "payments": TableSpec(
        columns={
            "order_id": ColumnSpec("string"),
            "payment_sequential": ColumnSpec("integer"),
            "payment_type": ColumnSpec("string"),
            "payment_installments": ColumnSpec("integer"),
            "payment_value": ColumnSpec("float"),
        },
        natural_key=("order_id", "payment_sequential"),
    ),

    "customers": TableSpec(
        columns={
            "customer_id": ColumnSpec("string"),
            "customer_unique_id": ColumnSpec("string"),
            "customer_city": ColumnSpec("string"),
            "customer_state": ColumnSpec("string"),
        },
        natural_key=("customer_id",),
    ),
}

NUMERIC_RULES = {
    "order_items": {
        "price": {"minimum": 0, "inclusive": True},
        "freight_value": {"minimum": 0, "inclusive": True},
    },
    "payments": {
        "payment_value": {"minimum": 0, "inclusive": False},
    },
}


OPTIONAL_TIMESTAMP_COLUMNS = {
    "orders": (
        "order_approved_at",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ),
}


def get_table_spec(table_name: str) -> TableSpec:
    """Return the schema for a table, raising an error for unknown tables."""

    if table_name not in TABLE_SCHEMAS:
        raise ValueError(f"Unknown table: {table_name}")

    return TABLE_SCHEMAS[table_name]
