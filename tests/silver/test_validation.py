
import pytest

from processing.validation import validate_row, convert_value, is_empty


# ---------------------------------------------------------
# 1. Test empty-value detection
# ---------------------------------------------------------

def test_is_empty():
    assert is_empty(None)
    assert is_empty("")
    assert is_empty("   ")

    assert not is_empty("hello")
    assert not is_empty(0)


# ---------------------------------------------------------
# 2. Test datatype conversion
# ---------------------------------------------------------

def test_convert_string():
    assert convert_value("  hello  ", "string") == "hello"


def test_convert_integer():
    assert convert_value("42", "integer") == 42


def test_convert_float():
    assert convert_value("12.5", "float") == 12.5


def test_convert_invalid_integer():
    with pytest.raises(ValueError):
        convert_value("abc", "integer")


def test_convert_invalid_timestamp():
    with pytest.raises(ValueError):
        convert_value("not-a-date", "timestamp")


# ---------------------------------------------------------
# 3. Test valid orders
# ---------------------------------------------------------

def test_valid_order():
    row = {
        "order_id": "order_001",
        "customer_id": "customer_001",
        "order_status": "delivered",
        "order_purchase_timestamp": "2018-01-10T10:30:00",
        "order_approved_at": "2018-01-10T11:00:00",
        "order_delivered_customer_date": "2018-01-15T12:00:00",
        "order_estimated_delivery_date": "2018-01-20T00:00:00"
    }

    cleaned, errors = validate_row("orders", row)

    assert errors == []
    assert cleaned["order_id"] == "order_001"


# ---------------------------------------------------------
# 4. Test optional timestamps
# ---------------------------------------------------------

def test_missing_optional_timestamp_is_allowed():
    row = {
        "order_id": "order_002",
        "customer_id": "customer_002",
        "order_status": "processing",
        "order_purchase_timestamp": "2018-01-10T10:30:00",
        "order_approved_at": "",
        "order_delivered_customer_date": None,
        "order_estimated_delivery_date": None
    }

    cleaned, errors = validate_row("orders", row)

    assert errors == []
    assert cleaned["order_delivered_customer_date"] is None


# ---------------------------------------------------------
# 5. Test missing required values
# ---------------------------------------------------------

def test_missing_required_order_id():
    row = {
        "customer_id": "customer_001",
        "order_status": "delivered",
        "order_purchase_timestamp": "2018-01-10T10:30:00"
    }

    cleaned, errors = validate_row("orders", row)

    assert cleaned is None
    assert any("order_id" in error for error in errors)


# ---------------------------------------------------------
# 6. Test invalid numeric values
# ---------------------------------------------------------

def test_negative_item_price():
    row = {
        "order_id": "order_001",
        "order_item_id": "1",
        "product_id": "product_001",
        "seller_id": "seller_001",
        "price": "-100",
        "freight_value": "10"
    }

    cleaned, errors = validate_row("order_items", row)

    assert cleaned is None
    assert any("price" in error for error in errors)


def test_negative_freight():
    row = {
        "order_id": "order_001",
        "order_item_id": "1",
        "product_id": "product_001",
        "seller_id": "seller_001",
        "price": "100",
        "freight_value": "-10"
    }

    cleaned, errors = validate_row("order_items", row)

    assert cleaned is None
    assert any("freight_value" in error for error in errors)


def test_zero_payment_value():
    row = {
        "order_id": "order_001",
        "payment_sequential": "1",
        "payment_type": "credit_card",
        "payment_installments": "1",
        "payment_value": "0"
    }

    cleaned, errors = validate_row("payments", row)

    assert cleaned is None
    assert any("payment_value" in error for error in errors)


# ---------------------------------------------------------
# 7. Test valid payments
# ---------------------------------------------------------

def test_valid_payment():
    row = {
        "order_id": "order_001",
        "payment_sequential": "1",
        "payment_type": "credit_card",
        "payment_installments": "2",
        "payment_value": "150.50"
    }

    cleaned, errors = validate_row("payments", row)

    assert errors == []
    assert cleaned["payment_value"] == 150.50


# ---------------------------------------------------------
# 8. Test valid customer
# ---------------------------------------------------------

def test_valid_customer():
    row = {
        "customer_id": "customer_001",
        "customer_unique_id": "unique_001",
        "customer_city": "Recife",
        "customer_state": "PE"
    }

    cleaned, errors = validate_row("customers", row)

    assert errors == []
    assert cleaned["customer_id"] == "customer_001"


# ---------------------------------------------------------
# 9. Test invalid table name
# ---------------------------------------------------------

def test_unknown_table():
    with pytest.raises(ValueError):
        validate_row("unknown_table", {})
