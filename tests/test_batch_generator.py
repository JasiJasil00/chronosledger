import json
from pathlib import Path
import pandas as pd
from producer.batch_generator import generate_batches


def test_generate_batches_sample(tmp_path):
    raw_dir = Path("data/raw")
    assert (raw_dir / "olist_orders_dataset.csv").exists(), "Raw Olist CSVs missing in data/raw/"

    manifests = generate_batches(raw_dir=raw_dir, out_dir=tmp_path, sample_size=200)

    b1_dir = tmp_path / "batch_001"
    b2_dir = tmp_path / "batch_002"

    # Verify expected files exist
    for fname in manifests["batch_001"]["expected_files"] + ["manifest.json"]:
        assert (b1_dir / fname).exists()
    for fname in manifests["batch_002"]["expected_files"] + ["manifest.json"]:
        assert (b2_dir / fname).exists()

    # Verify order-aware holdback: sample delayed order IDs must NOT be in Batch 1 payments
    b1_payments = pd.read_csv(b1_dir / "payments.csv")
    b1_orders = pd.read_csv(b1_dir / "orders.csv")
    b2_payments = pd.read_csv(b2_dir / "payments.csv")

    delayed_samples = set(manifests["batch_001"]["stats"]["sample_delayed_order_ids"])
    assert delayed_samples.isdisjoint(set(b1_payments["order_id"]))
    assert delayed_samples.issubset(set(b2_payments["order_id"]))

    # Verify orphan payments do not exist in orders
    orphans = b2_payments[b2_payments["order_id"].fillna("").str.startswith("orphan_order_")]
    assert len(orphans) == manifests["batch_002"]["injected_stats"]["orphan_payments"]
    assert set(orphans["order_id"]).isdisjoint(set(b1_orders["order_id"]))

    # Verify invalid records were injected
    assert (b2_payments["payment_value"] <= 0).any()
    assert b2_payments["order_id"].isna().any()
