from typing import Optional
import argparse
import json
from pathlib import Path
import numpy as np
import pandas as pd

SEED = 42


def generate_batches(raw_dir: Path, out_dir: Path, sample_size: Optional[int] = None) -> dict:
    rng = np.random.default_rng(SEED)

    orders = pd.read_csv(raw_dir / "olist_orders_dataset.csv")
    items = pd.read_csv(raw_dir / "olist_order_items_dataset.csv")
    payments = pd.read_csv(raw_dir / "olist_order_payments_dataset.csv")
    customers = pd.read_csv(raw_dir / "olist_customers_dataset.csv")

    if sample_size is not None and sample_size < len(orders):
        orders = orders.sample(n=sample_size, random_state=SEED).reset_index(drop=True)
        valid_order_ids = set(orders["order_id"])
        items = items[items["order_id"].isin(valid_order_ids)].reset_index(drop=True)
        payments = payments[payments["order_id"].isin(valid_order_ids)].reset_index(drop=True)
        valid_cust_ids = set(orders["customer_id"])
        customers = customers[customers["customer_id"].isin(valid_cust_ids)].reset_index(drop=True)

    # --- BATCH 1: Order-aware 90/10 payment split ---
    unique_pay_orders = payments["order_id"].dropna().unique()
    n_delayed_orders = max(1, int(round(0.10 * len(unique_pay_orders))))
    delayed_order_ids = set(rng.choice(unique_pay_orders, size=n_delayed_orders, replace=False))

    b1_payments = payments[~payments["order_id"].isin(delayed_order_ids)].copy()
    b2_delayed_payments = payments[payments["order_id"].isin(delayed_order_ids)].copy()

    b1_dir = out_dir / "batch_001"
    b1_dir.mkdir(parents=True, exist_ok=True)

    orders.to_csv(b1_dir / "orders.csv", index=False)
    items.to_csv(b1_dir / "order_items.csv", index=False)
    customers.to_csv(b1_dir / "customers.csv", index=False)
    b1_payments.to_csv(b1_dir / "payments.csv", index=False)

    b1_manifest = {
        "batch_id": "batch_001",
        "attempt_id": "attempt_001",
        "seed": SEED,
        "expected_files": ["orders.csv", "order_items.csv", "customers.csv", "payments.csv"],
        "row_counts": {
            "orders.csv": int(len(orders)),
            "order_items.csv": int(len(items)),
            "customers.csv": int(len(customers)),
            "payments.csv": int(len(b1_payments)),
        },
        "stats": {
            "total_original_payments": int(len(payments)),
            "delayed_order_count": int(len(delayed_order_ids)),
            "delayed_payment_rows": int(len(b2_delayed_payments)),
            "sample_delayed_order_ids": sorted(list(delayed_order_ids))[:10],
        },
    }
    (b1_dir / "manifest.json").write_text(json.dumps(b1_manifest, indent=2))

    # --- BATCH 2: Delayed payments + 5% duplicates + 1% orphans + 2% invalid ---
    # Denominator documented: total original payments (len(payments))
    total_orig_payments = len(payments)

    # 1) ~5% replayed duplicate payment rows (sampled from Batch 1)
    n_dup_payments = max(1, int(round(0.05 * total_orig_payments)))
    b2_dup_payments = b1_payments.sample(
        n=min(n_dup_payments, len(b1_payments)), random_state=SEED
    ).copy()

    # 2) ~1% synthetic orphan payments (valid fields, nonexistent order_id)
    n_orphans = max(1, int(round(0.01 * total_orig_payments)))
    b2_orphan_payments = pd.DataFrame({
        "order_id": [f"orphan_order_{i:06d}" for i in range(1, n_orphans + 1)],
        "payment_sequential": [1] * n_orphans,
        "payment_type": ["credit_card"] * n_orphans,
        "payment_installments": [1] * n_orphans,
        "payment_value": [99.99] * n_orphans,
    })

    # 3) ~2% injected invalid payment records (zero/negative value, null order_id, null key)
    n_inv_payments = max(3, int(round(0.02 * total_orig_payments)))
    b2_inv_payments = b1_payments.sample(
        n=min(n_inv_payments, len(b1_payments)), random_state=SEED + 1
    ).copy().reset_index(drop=True)
    third = max(1, len(b2_inv_payments) // 3)
    b2_inv_payments.loc[:third - 1, "payment_value"] = -50.0
    b2_inv_payments.loc[third:2 * third - 1, "order_id"] = None
    b2_inv_payments.loc[2 * third:, "payment_sequential"] = None

    b2_payments = pd.concat(
        [b2_delayed_payments, b2_dup_payments, b2_orphan_payments, b2_inv_payments],
        ignore_index=True,
    )

    # Batch 2 orders: small duplicate replay + invalid rows (null order_id, bad timestamp)
    n_b2_orders_dup = max(2, int(round(0.01 * len(orders))))
    n_b2_orders_inv = max(2, int(round(0.005 * len(orders))))
    b2_orders_dup = orders.sample(n=min(n_b2_orders_dup, len(orders)), random_state=SEED).copy()
    b2_orders_inv = orders.sample(
        n=min(n_b2_orders_inv, len(orders)), random_state=SEED + 2
    ).copy().reset_index(drop=True)
    half_o = max(1, len(b2_orders_inv) // 2)
    b2_orders_inv.loc[:half_o - 1, "order_id"] = None
    b2_orders_inv.loc[half_o:, "order_purchase_timestamp"] = "INVALID_TIMESTAMP"
    b2_orders = pd.concat([b2_orders_dup, b2_orders_inv], ignore_index=True)

    # Batch 2 order_items: small duplicate replay + invalid rows (negative price/freight, null key)
    n_b2_items_dup = max(2, int(round(0.01 * len(items))))
    n_b2_items_inv = max(3, int(round(0.005 * len(items))))
    b2_items_dup = items.sample(n=min(n_b2_items_dup, len(items)), random_state=SEED).copy()
    b2_items_inv = items.sample(
        n=min(n_b2_items_inv, len(items)), random_state=SEED + 3
    ).copy().reset_index(drop=True)
    third_i = max(1, len(b2_items_inv) // 3)
    b2_items_inv.loc[:third_i - 1, "price"] = -25.0
    b2_items_inv.loc[third_i:2 * third_i - 1, "freight_value"] = -10.0
    b2_items_inv.loc[2 * third_i:, "order_item_id"] = None
    b2_items = pd.concat([b2_items_dup, b2_items_inv], ignore_index=True)

    b2_dir = out_dir / "batch_002"
    b2_dir.mkdir(parents=True, exist_ok=True)

    b2_payments.to_csv(b2_dir / "payments.csv", index=False)
    b2_orders.to_csv(b2_dir / "orders.csv", index=False)
    b2_items.to_csv(b2_dir / "order_items.csv", index=False)

    b2_manifest = {
        "batch_id": "batch_002",
        "attempt_id": "attempt_001",
        "seed": SEED,
        "expected_files": ["orders.csv", "order_items.csv", "payments.csv"],
        "row_counts": {
            "orders.csv": int(len(b2_orders)),
            "order_items.csv": int(len(b2_items)),
            "payments.csv": int(len(b2_payments)),
        },
        "injected_stats": {
            "denominator_payments": int(total_orig_payments),
            "delayed_payments": int(len(b2_delayed_payments)),
            "duplicate_payments": int(len(b2_dup_payments)),
            "orphan_payments": int(len(b2_orphan_payments)),
            "invalid_payments": int(len(b2_inv_payments)),
            "duplicate_orders": int(len(b2_orders_dup)),
            "invalid_orders": int(len(b2_orders_inv)),
            "duplicate_order_items": int(len(b2_items_dup)),
            "invalid_order_items": int(len(b2_items_inv)),
        },
    }
    (b2_dir / "manifest.json").write_text(json.dumps(b2_manifest, indent=2))

    return {"batch_001": b1_manifest, "batch_002": b2_manifest}


def main():
    parser = argparse.ArgumentParser(description="Generate ChronosLedger Batch 1 and Batch 2 datasets.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--out-dir", type=Path, default=Path("data/generated"))
    parser.add_argument("--sample", type=int, default=None, help="Optional order sample size for fast testing")
    args = parser.parse_args()

    manifests = generate_batches(args.raw_dir, args.out_dir, sample_size=args.sample)
    print(json.dumps(manifests, indent=2))


if __name__ == "__main__":
    main()
