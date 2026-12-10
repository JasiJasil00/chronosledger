"""
Member 4 Unit & Lifecycle Tests — Batch 1 -> Batch 2 Transition & Replay Idempotency.

Runs locally with standard Python (`python -m unittest tests/test_gold_idempotency.py`)
and provides `run_databricks_idempotency_assertion(spark, catalog_name)` for live
Databricks verification during Demo 3.
"""

from datetime import datetime
from decimal import Decimal
import unittest

try:
    from tests.gold.test_gold_reconciliation import (
        aggregate_state_monthly_kpis,
        reconcile_silver_snapshot,
    )
except ImportError:
    try:
        from tests.test_gold_reconciliation import (
            aggregate_state_monthly_kpis,
            reconcile_silver_snapshot,
        )
    except ImportError:
        from test_gold_reconciliation import (
            aggregate_state_monthly_kpis,
            reconcile_silver_snapshot,
        )


def deduplicate_by_natural_key(records, key_fields):
    """Mirrors Member 3 Silver natural-key deduplication prior to Gold reconciliation."""
    deduped = {}
    for rec in records:
        key = tuple(rec[f] for f in key_fields)
        deduped[key] = rec
    return list(deduped.values())


class TestGoldBatchTransitionAndIdempotency(unittest.TestCase):
    def setUp(self):
        self.batch1_orders = [
            {
                "order_id": "ORD_MATCH_001",
                "customer_id": "CUST_001",
                "order_purchase_timestamp": datetime(2018, 1, 5, 10, 0, 0),
                "order_delivered_customer_date": datetime(2018, 1, 18, 14, 30, 0),
                "order_estimated_delivery_date": datetime(2018, 1, 15, 0, 0, 0),
            },
            {
                "order_id": "ORD_PENDING_002",
                "customer_id": "CUST_002",
                "order_purchase_timestamp": datetime(2018, 1, 12, 9, 30, 0),
                "order_delivered_customer_date": None,
                "order_estimated_delivery_date": datetime(2018, 1, 25, 0, 0, 0),
            },
        ]
        self.batch1_items = [
            {"order_id": "ORD_MATCH_001", "order_item_id": 1, "price": "100.00", "freight_value": "15.00"},
            {"order_id": "ORD_PENDING_002", "order_item_id": 1, "price": "200.00", "freight_value": "20.00"},
        ]
        self.batch1_payments = [
            {"order_id": "ORD_MATCH_001", "payment_sequential": 1, "payment_value": "115.00"},
        ]
        self.batch1_customers = [
            {"customer_id": "CUST_001", "customer_unique_id": "HUMAN_A", "customer_state": "SP"},
            {"customer_id": "CUST_002", "customer_unique_id": "HUMAN_B", "customer_state": "SP"},
        ]

        # Batch 2 brings:
        # 1) Delayed payment for ORD_PENDING_002 (220.00)
        # 2) Replayed duplicate payment for ORD_MATCH_001 (115.00)
        # 3) Synthetic orphan payment ORD_ORPHAN_999 (45.00)
        self.batch2_payments = [
            {"order_id": "ORD_PENDING_002", "payment_sequential": 1, "payment_value": "220.00"},
            {"order_id": "ORD_MATCH_001", "payment_sequential": 1, "payment_value": "115.00"},
            {"order_id": "ORD_ORPHAN_999", "payment_sequential": 1, "payment_value": "45.00"},
        ]

    def test_batch1_to_batch2_transition_and_replay_idempotency(self):
        # --- After Batch 1 ---
        b1_facts = {
            r["order_id"]: r
            for r in reconcile_silver_snapshot(
                self.batch1_orders, self.batch1_items, self.batch1_payments, self.batch1_customers
            )
        }
        self.assertEqual(len(b1_facts), 2)
        self.assertEqual(b1_facts["ORD_PENDING_002"]["reconciliation_status"], "UNPAID_PENDING")
        self.assertEqual(b1_facts["ORD_PENDING_002"]["paid_total"], Decimal("0.00"))

        # --- After Batch 2 ---
        silver_payments_b2 = deduplicate_by_natural_key(
            self.batch1_payments + self.batch2_payments, ["order_id", "payment_sequential"]
        )
        b2_facts_list = reconcile_silver_snapshot(
            self.batch1_orders, self.batch1_items, silver_payments_b2, self.batch1_customers
        )
        b2_facts = {r["order_id"]: r for r in b2_facts_list}
        b2_kpis = aggregate_state_monthly_kpis(b2_facts_list)

        self.assertEqual(len(b2_facts), 3)
        self.assertEqual(b2_facts["ORD_PENDING_002"]["reconciliation_status"], "MATCHED")
        self.assertEqual(b2_facts["ORD_PENDING_002"]["paid_total"], Decimal("220.00"))
        self.assertEqual(b2_facts["ORD_ORPHAN_999"]["reconciliation_status"], "ORPHAN_PAYMENT")

        # --- After Replaying Batch 2 ---
        silver_payments_replay = deduplicate_by_natural_key(
            silver_payments_b2 + self.batch2_payments, ["order_id", "payment_sequential"]
        )
        replay_facts_list = reconcile_silver_snapshot(
            self.batch1_orders, self.batch1_items, silver_payments_replay, self.batch1_customers
        )
        replay_kpis = aggregate_state_monthly_kpis(replay_facts_list)

        self.assertEqual(len(replay_facts_list), len(b2_facts_list))
        self.assertEqual(
            sum(r["expected_total"] for r in replay_facts_list),
            sum(r["expected_total"] for r in b2_facts_list),
        )
        self.assertEqual(
            sum(r["paid_total"] for r in replay_facts_list),
            sum(r["paid_total"] for r in b2_facts_list),
        )
        self.assertEqual(replay_kpis, b2_kpis)

    def test_orphan_payment_resolves_when_delayed_order_arrives(self):
        # First only orphan payment exists -> partition (0, 0)
        facts_before = {
            r["order_id"]: r
            for r in reconcile_silver_snapshot(
                self.batch1_orders, self.batch1_items, self.batch1_payments + [self.batch2_payments[2]], self.batch1_customers
            )
        }
        self.assertEqual(facts_before["ORD_ORPHAN_999"]["reconciliation_status"], "ORPHAN_PAYMENT")
        self.assertEqual((facts_before["ORD_ORPHAN_999"]["purchase_year"], facts_before["ORD_ORPHAN_999"]["purchase_month"]), (0, 0))

        # Later the real order & item arrive -> transitions to MATCHED in (2018, 2) with 1 row
        late_orders = self.batch1_orders + [
            {
                "order_id": "ORD_ORPHAN_999",
                "customer_id": "CUST_999",
                "order_purchase_timestamp": datetime(2018, 2, 10, 12, 0, 0),
                "order_delivered_customer_date": datetime(2018, 2, 14, 12, 0, 0),
                "order_estimated_delivery_date": datetime(2018, 2, 20, 0, 0, 0),
            }
        ]
        late_items = self.batch1_items + [
            {"order_id": "ORD_ORPHAN_999", "order_item_id": 1, "price": "40.00", "freight_value": "5.00"}
        ]
        late_customers = self.batch1_customers + [
            {"customer_id": "CUST_999", "customer_unique_id": "HUMAN_Z", "customer_state": "MG"}
        ]

        facts_after_list = reconcile_silver_snapshot(
            late_orders, late_items, self.batch1_payments + [self.batch2_payments[2]], late_customers
        )
        facts_after = {r["order_id"]: r for r in facts_after_list}
        self.assertEqual(len(facts_after_list), 3)
        self.assertEqual(facts_after["ORD_ORPHAN_999"]["reconciliation_status"], "MATCHED")
        self.assertEqual((facts_after["ORD_ORPHAN_999"]["purchase_year"], facts_after["ORD_ORPHAN_999"]["purchase_month"]), (2018, 2))


def capture_databricks_snapshot(spark, catalog_name: str, silver_schema: str = "silver", gold_schema: str = "gold") -> dict:
    """Capture baseline metrics before replaying Batch 2 in Databricks (Demo 3)."""
    silver_fqn = f"`{catalog_name}`.`{silver_schema}`"
    gold_fqn = f"`{catalog_name}`.`{gold_schema}`"

    silver_pay_cnt = spark.sql(f"SELECT COUNT(*) AS cnt FROM {silver_fqn}.payments").collect()[0]["cnt"]
    gold_row = spark.sql(f"""
        SELECT
            COUNT(*) AS gold_rows,
            CAST(COALESCE(SUM(expected_total), 0.00) AS DECIMAL(18,2)) AS sum_expected,
            CAST(COALESCE(SUM(paid_total), 0.00) AS DECIMAL(18,2)) AS sum_paid
        FROM {gold_fqn}.fact_order_reconciliation
    """).collect()[0]

    status_dist = {
        r["reconciliation_status"]: r["cnt"]
        for r in spark.sql(f"""
            SELECT reconciliation_status, COUNT(*) AS cnt
            FROM {gold_fqn}.fact_order_reconciliation
            GROUP BY reconciliation_status
        """).collect()
    }

    return {
        "silver_payment_count": silver_pay_cnt,
        "gold_row_count": gold_row["gold_rows"],
        "sum_expected": str(gold_row["sum_expected"]),
        "sum_paid": str(gold_row["sum_paid"]),
        "status_distribution": status_dist,
    }


def assert_databricks_idempotent_replay(before_snapshot: dict, after_snapshot: dict):
    """Assert zero count or revenue change between before-replay and after-replay snapshots."""
    assert before_snapshot == after_snapshot, (
        f"Idempotency check failed!\nBefore: {before_snapshot}\nAfter : {after_snapshot}"
    )
    print("PASS: Batch 2 replay produced identical Silver and Gold counts and totals.")


if __name__ == "__main__":
    unittest.main()
