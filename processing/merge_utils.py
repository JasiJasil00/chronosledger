from processing.schemas import get_table_spec


def deduplicate_records(table_name, records):
    spec = get_table_spec(table_name)
    natural_key = spec.natural_key

    unique_records = {}
    duplicate_count = 0

    for record in records:

        key = tuple(record[column] for column in natural_key)

        if key not in unique_records:
            unique_records[key] = record

        elif unique_records[key] == record:
            duplicate_count += 1

        else:
            raise ValueError(
                f"Conflicting records for {table_name} "
                f"with natural key {key}"
            )

    return list(unique_records.values()), duplicate_count