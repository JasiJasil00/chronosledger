"""
Member 4 Unit & Integration Tests — Gold Order Reconciliation & Monthly KPIs.

Runs locally with standard Python (`python -m unittest discover -s tests/gold`)
to validate all financial, SLA, precedence, and KPI denominator rules, and also exposes
`assert_databricks_gold_tables(spark, catalog_name)` to validate live Delta tables in Databricks.
"""

from collections import defaultdict
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
import unittest


TOLERANCE = Decimal("0.01")


def classify_reconciliation_status(order_exists: bool, expected_total: Decimal, paid_total: Decimal) -> str:
    """Exact status precedence defined in docs/interfaces.md."""
    if not order_exists and paid_total > Decimal("0.00"):
        return "ORPHAN_PAYMENT"
    if order_exists and paid_total == Decimal("0.00"):
        return "UNPAID_PENDING"
    if order_exists and abs(expected_total - paid_total) <= TOLERANCE:
        return "MATCHED"
    return "AMOUNT_MISMATCH"


def compute_delivery_sla(delivered_at: datetime | None, estimated_at: datetime | None):
    """Returns (is_late_delivery, delivery_delay_days) or (None, None) when missing."""
    if delivered_at is None or estimated_at is None:
        return None, None
    is_late = delivered_at > estimated_at
    seconds_diff = Decimal(str((delivered_at - estimated_at).total_seconds()))
    delay_days = (seconds_diff / Decimal("86400")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return is_late, delay_days


def reconcile_silver_snapshot(orders, order_items, payments, customers):
    """Pure-Python reference model mirroring processing/gold_reconciliation.py."""
    orders_by_id = {o["order_id"]: o for o in orders}
    customers_by_id = {c["customer_id"]: c for c in customers}

    expected_by_order = defaultdict(lambda: Decimal("0.00"))
    for item in order_items:
        expected_by_order[item["order_id"]] += Decimal(str(item["price"])) + Decimal(str(item["freight_value"]))

    paid_by_order = defaultdict(lambda: Decimal("0.00"))
    for pay in payments:
        paid_by_order[pay["order_id"]] += Decimal(str(pay["payment_value"]))

    all_order_ids = sorted(set(orders_by_id.keys()) | set(paid_by_order.keys()))
    facts = []

    for oid in all_order_ids:
        order = orders_by_id.get(oid)
        expected_total = expected_by_order[oid].quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        paid_total = paid_by_order[oid].quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        order_exists = order is not None
        if not order_exists and paid_total <= Decimal("0.00"):
            continue

        status = classify_reconciliation_status(order_exists, expected_total, paid_total)

        if order_exists:
            cust = customers_by_id.get(order["customer_id"], {})
            is_late, delay_days = compute_delivery_sla(
                order["order_delivered_customer_date"],
                order["order_estimated_delivery_date"],
            )
            purchase_ts = order["order_purchase_timestamp"]
            facts.append(
                {
                    "order_id": oid,
                    "customer_id": order["customer_id"],
                    "customer_unique_id": cust.get("customer_unique_id"),
                    "customer_state": cust.get("customer_state"),
                    "expected_total": expected_total,
                    "paid_total": paid_total,
                    "reconciliation_status": status,
                    "is_late_delivery": is_late,
                    "delivery_delay_days": delay_days,
                    "purchase_year": purchase_ts.year,
                    "purchase_month": purchase_ts.month,
                }
            )
        else:
            facts.append(
                {
                    "order_id": oid,
                    "customer_id": None,
                    "customer_unique_id": None,
                    "customer_state": None,
                    "expected_total": Decimal("0.00"),
                    "paid_total": paid_total,
                    "reconciliation_status": status,
                    "is_late_delivery": None,
                    "delivery_delay_days": None,
                    "purchase_year": 0,
                    "purchase_month": 0,
                }
            )

    return facts


def aggregate_state_monthly_kpis(facts):
    """Pure-Python reference model mirroring processing/monthly_kpis.py."""
    grouped = defaultdict(list)
    for row in facts:
        if row["reconciliation_status"] == "ORPHAN_PAYMENT" or row["customer_state"] is None:
            continue
        grouped[(row["purchase_year"], row["purchase_month"], row["customer_state"])].append(row)

    kpis = {}
    for key, rows in grouped.items():
        total_orders = len(rows)
        total_expected_gmv = sum((r["expected_total"] for r in rows), Decimal("0.00"))
        total_paid_total = sum((r["paid_total"] for r in rows), Decimal("0.00"))
        unique_customers = len({r["customer_unique_id"] for r in rows if r["customer_unique_id"] is not None})
        mismatch_count = sum(1 for r in rows if r["reconciliation_status"] == "AMOUNT_MISMATCH")
        evaluable_rows = [r for r in rows if r["is_late_delivery"] is not None]
        evaluable_count = len(evaluable_rows)
        late_count = sum(1 for r in evaluable_rows if r["is_late_delivery"] is True)

        mismatch_rate = (Decimal(mismatch_count) * Decimal("100") / Decimal(total_orders)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        late_rate = (
            (Decimal(late_count) * Decimal("100") / Decimal(evaluable_count)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            if evaluable_count > 0
            else None
        )

        kpis[key] = {
            "total_orders": total_orders,
            "total_expected_gmv": total_expected_gmv,
            "total_paid_total": total_paid_total,
            "unique_customers": unique_customers,
            "amount_mismatch_count": mismatch_count,
            "mismatch_rate_pct": mismatch_rate,
            "evaluable_delivery_count": evaluable_count,
            "late_delivery_count": late_count,
            "late_delivery_rate_pct": late_rate,
        }
    return kpis


class TestGoldReconciliationRules(unittest.TestCase):
    def setUp(self):
        self.orders = [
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
            {
                "order_id": "ORD_MISMATCH_003",
                "customer_id": "CUST_003",
                "order_purchase_timestamp": datetime(2018, 1, 20, 16, 0, 0),
                "order_delivered_customer_date": datetime(2018, 1, 24, 12, 0, 0),
                "order_estimated_delivery_date": datetime(2018, 1, 28, 0, 0, 0),
            },
            {
                "order_id": "ORD_ZERO_004",
                "customer_id": "CUST_004",
                "order_purchase_timestamp": datetime(2018, 2, 2, 11, 0, 0),
                "order_delivered_customer_date": None,
                "order_estimated_delivery_date": datetime(2018, 2, 15, 0, 0, 0),
            },
            {
                "order_id": "ORD_REPEAT_005",
                "customer_id": "CUST_005",
                "order_purchase_timestamp": datetime(2018, 1, 25, 18, 0, 0),
                "order_delivered_customer_date": datetime(2018, 2, 5, 10, 0, 0),
                "order_estimated_delivery_date": datetime(2018, 2, 2, 0, 0, 0),
            },
        ]
        self.order_items = [
            {"order_id": "ORD_MATCH_001", "order_item_id": 1, "price": "100.00", "freight_value": "15.00"},
            {"order_id": "ORD_MATCH_001", "order_item_id": 2, "price": "50.00", "freight_value": "10.00"},
            {"order_id": "ORD_PENDING_002", "order_item_id": 1, "price": "200.00", "freight_value": "20.00"},
            {"order_id": "ORD_MISMATCH_003", "order_item_id": 1, "price": "90.00", "freight_value": "10.00"},
            {"order_id": "ORD_REPEAT_005", "order_item_id": 1, "price": "75.00", "freight_value": "10.00"},
        ]
        self.payments = [
            {"order_id": "ORD_MATCH_001", "payment_sequential": 1, "payment_value": "50.00"},
            {"order_id": "ORD_MATCH_001", "payment_sequential": 2, "payment_value": "125.00"},
            {"order_id": "ORD_MISMATCH_003", "payment_sequential": 1, "payment_value": "80.00"},
            {"order_id": "ORD_REPEAT_005", "payment_sequential": 1, "payment_value": "85.00"},
            {"order_id": "ORD_ORPHAN_999", "payment_sequential": 1, "payment_value": "64.50"},
        ]
        self.customers = [
            {"customer_id": "CUST_001", "customer_unique_id": "HUMAN_A", "customer_state": "SP"},
            {"customer_id": "CUST_002", "customer_unique_id": "HUMAN_B", "customer_state": "SP"},
            {"customer_id": "CUST_003", "customer_unique_id": "HUMAN_C", "customer_state": "RJ"},
            {"customer_id": "CUST_004", "customer_unique_id": "HUMAN_D", "customer_state": "MG"},
            {"customer_id": "CUST_005", "customer_unique_id": "HUMAN_A", "customer_state": "SP"},
        ]

    def test_anti_cartesian_pre_aggregation(self):
        facts = {r["order_id"]: r for r in reconcile_silver_snapshot(
            self.orders, self.order_items, self.payments, self.customers
        )}
        # 2 items (115 + 60 = 175) and 2 payments (50 + 125 = 175); raw join would double both to 350!
        self.assertEqual(facts["ORD_MATCH_001"]["expected_total"], Decimal("175.00"))
        self.assertEqual(facts["ORD_MATCH_001"]["paid_total"], Decimal("175.00"))
        self.assertEqual(facts["ORD_MATCH_001"]["reconciliation_status"], "MATCHED")

    def test_tolerance_boundary_and_zero_value_precedence(self):
        self.assertEqual(classify_reconciliation_status(True, Decimal("100.00"), Decimal("100.01")), "MATCHED")
        self.assertEqual(classify_reconciliation_status(True, Decimal("100.00"), Decimal("100.02")), "AMOUNT_MISMATCH")
        # Zero-item unpaid order must stay UNPAID_PENDING, never MATCHED
        self.assertEqual(classify_reconciliation_status(True, Decimal("0.00"), Decimal("0.00")), "UNPAID_PENDING")

    def test_orphan_payment_and_unknown_partition(self):
        facts = {r["order_id"]: r for r in reconcile_silver_snapshot(
            self.orders, self.order_items, self.payments, self.customers
        )}
        orphan = facts["ORD_ORPHAN_999"]
        self.assertEqual(orphan["reconciliation_status"], "ORPHAN_PAYMENT")
        self.assertEqual(orphan["expected_total"], Decimal("0.00"))
        self.assertEqual(orphan["paid_total"], Decimal("64.50"))
        self.assertEqual((orphan["purchase_year"], orphan["purchase_month"]), (0, 0))
        self.assertIsNone(orphan["customer_state"])

    def test_delivery_sla_signed_and_null_rules(self):
        facts = {r["order_id"]: r for r in reconcile_silver_snapshot(
            self.orders, self.order_items, self.payments, self.customers
        )}
        # Missing delivery date -> both NULL
        self.assertIsNone(facts["ORD_PENDING_002"]["is_late_delivery"])
        self.assertIsNone(facts["ORD_PENDING_002"]["delivery_delay_days"])

        # Late delivery -> True and positive fractional days (3 days + 14.5h = 3.60 days)
        self.assertTrue(facts["ORD_MATCH_001"]["is_late_delivery"])
        self.assertEqual(facts["ORD_MATCH_001"]["delivery_delay_days"], Decimal("3.60"))

        # Early delivery -> False and negative fractional days (-3.50 days)
        self.assertFalse(facts["ORD_MISMATCH_003"]["is_late_delivery"])
        self.assertEqual(facts["ORD_MISMATCH_003"]["delivery_delay_days"], Decimal("-3.50"))

    def test_monthly_kpis_unique_customers_and_denominators(self):
        facts = reconcile_silver_snapshot(self.orders, self.order_items, self.payments, self.customers)
        kpis = aggregate_state_monthly_kpis(facts)

        # SP in 2018-01 has 3 orders (MATCH_001, PENDING_002, REPEAT_005),
        # but only 2 unique humans (HUMAN_A bought twice, HUMAN_B once),
        # and only 2 evaluable deliveries (both late -> 100.00%, not 66.67%)
        sp_jan = kpis[(2018, 1, "SP")]
        self.assertEqual(sp_jan["total_orders"], 3)
        self.assertEqual(sp_jan["unique_customers"], 2)
        self.assertEqual(sp_jan["total_expected_gmv"], Decimal("480.00"))
        self.assertEqual(sp_jan["total_paid_total"], Decimal("260.00"))
        self.assertEqual(sp_jan["evaluable_delivery_count"], 2)
        self.assertEqual(sp_jan["late_delivery_count"], 2)
        self.assertEqual(sp_jan["late_delivery_rate_pct"], Decimal("100.00"))

        # Unknown partition (0, 0) orphan payment must be excluded from state KPIs
        self.assertNotIn((0, 0, None), kpis)


def assert_databricks_gold_tables(spark, catalog_name: str, gold_schema: str = "gold"):
    """Helper runnable inside Databricks after 02 and 03 notebooks complete."""
    gold_fqn = f"`{catalog_name}`.`{gold_schema}`"

    dup_count = spark.sql(f"""
        SELECT COUNT(*) AS cnt FROM (
            SELECT order_id FROM {gold_fqn}.fact_order_reconciliation
            GROUP BY order_id HAVING COUNT(*) > 1
        )
    """).collect()[0]["cnt"]
    assert dup_count == 0, f"Found {dup_count} duplicate order_id rows in fact_order_reconciliation"

    sla_violations = spark.sql(f"""
        SELECT COUNT(*) AS cnt FROM {gold_fqn}.fact_order_reconciliation
        WHERE order_delivered_customer_date IS NULL
          AND (is_late_delivery IS NOT NULL OR delivery_delay_days IS NOT NULL)
    """).collect()[0]["cnt"]
    assert sla_violations == 0, f"Found {sla_violations} non-null SLA rows when delivered date is NULL"

    orphan_kpi_rows = spark.sql(f"""
        SELECT COUNT(*) AS cnt FROM {gold_fqn}.agg_state_monthly_kpis
        WHERE purchase_year = 0 OR purchase_month = 0 OR customer_state IS NULL
    """).collect()[0]["cnt"]
    assert orphan_kpi_rows == 0, "Orphan partition/state leaked into agg_state_monthly_kpis"

    print("PASS: All live Databricks Gold structural invariants verified.")


if __name__ == "__main__":
    unittest.main()
