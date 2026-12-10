
from datetime import datetime
from math import isfinite

from processing.schemas import (
    get_table_spec,
    NUMERIC_RULES,
    OPTIONAL_TIMESTAMP_COLUMNS,
)


def is_empty(value):
    return value is None or (
        isinstance(value, str) and value.strip() == ""
    )


def convert_value(value, data_type):
    if data_type == "string":
        return str(value).strip()

    if data_type == "integer":
        return int(value)

    if data_type == "float":
        converted = float(value)

        if not isfinite(converted):
            raise ValueError("Value must be a finite number")

        return converted

    if data_type == "timestamp":
        if isinstance(value, datetime):
            return value

        return datetime.fromisoformat(str(value).strip())

    raise ValueError(f"Unsupported datatype: {data_type}")


def validate_row(table_name, row):
    spec = get_table_spec(table_name)

    cleaned_row = {}
    errors = []

    for column_name, column_spec in spec.columns.items():

        value = row.get(column_name)

        # 1. Check for missing or blank values.
        if is_empty(value):

            if column_spec.required:
                errors.append(f"{column_name}: required value is missing")

            else:
                cleaned_row[column_name] = None

            continue

        # 2. Convert the value to its expected datatype.
        try:
            converted_value = convert_value(
                value,
                column_spec.data_type
            )

            cleaned_row[column_name] = converted_value

        except (ValueError, TypeError, OverflowError):
            errors.append(
                f"{column_name}: invalid {column_spec.data_type} value"
            )

            continue

        table_rules = NUMERIC_RULES.get(table_name, {})
        column_rules = table_rules.get(column_name)

        if column_rules is not None:

            minimum = column_rules["minimum"]
            inclusive = column_rules["inclusive"]

            if inclusive and converted_value < minimum:
                errors.append(
                    f"{column_name}: value must be >= {minimum}"
                )

            elif not inclusive and converted_value <= minimum:
                errors.append(
                    f"{column_name}: value must be > {minimum}"
                )

        if column_spec.data_type == "timestamp":
            optional_columns = OPTIONAL_TIMESTAMP_COLUMNS.get(
                table_name, ()
            )

            if column_name in optional_columns:
                pass

    # 5. Return the result.
    if errors:
        return None, errors

    return cleaned_row, []
