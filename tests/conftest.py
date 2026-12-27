import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.append(str(SRC_DIR))

from root_cause_analysis import run_rca

DB_URI = os.getenv("DB_URI", "postgresql+psycopg2://datauser:datapass@localhost:5433/enterprise_dwh")
SCENARIO_REPORTS = []


@pytest.fixture(scope="session")
def db_engine():
    engine = create_engine(DB_URI)
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS quality.test_execution_logs (
                id SERIAL PRIMARY KEY,
                executed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                scenario_id TEXT,
                scenario_name TEXT,
                description TEXT,
                injected_fault TEXT,
                expected_outcome TEXT,
                actual_outcome TEXT,
                passed BOOLEAN,
                before_snapshot JSONB,
                after_snapshot JSONB,
                rca_summary TEXT
            );
        """))
    return engine


def reset_dwh_to_clean_baseline(engine):
    """6 şemalı veri ambarını temiz başlangıç durumuna döndürür."""
    orders_csv = PROJECT_ROOT / "data" / "generated" / "orders.csv"
    orders_df = pd.read_csv(orders_csv)

    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE raw.orders DROP COLUMN IF EXISTS campaign_code;"))
        conn.execute(text("""
            TRUNCATE TABLE raw.orders, raw.payments,
                           quality.injected_incidents, quality.quarantine_records,
                           quality.data_quality_metrics;
        """))

    orders_df.to_sql("orders", engine, schema="raw", if_exists="append", index=False)

    with engine.begin() as conn:
        conn.execute(text("UPDATE raw.orders SET loaded_at = CURRENT_TIMESTAMP;"))

    clean_orders = pd.read_sql(
        text("SELECT DISTINCT ON (order_id) order_id, amount, order_date FROM raw.orders WHERE order_id IS NOT NULL"),
        engine,
    )
    rng = np.random.default_rng(seed=42)
    payments_df = pd.DataFrame({
        "payment_id": [f"PAY-{i:07d}" for i in range(1, len(clean_orders) + 1)],
        "order_id": clean_orders["order_id"],
        "payment_method": rng.choice(["CREDIT_CARD", "EFT_HAVALE", "DIGITAL_WALLET"], size=len(clean_orders), p=[0.65, 0.20, 0.15]),
        "payment_status": rng.choice(["PAID", "FAILED"], size=len(clean_orders), p=[0.96, 0.04]),
        "paid_amount": pd.to_numeric(clean_orders["amount"], errors="coerce").fillna(0.0),
        "paid_at": pd.to_datetime(clean_orders["order_date"]) + pd.to_timedelta(rng.integers(1, 15, size=len(clean_orders)), unit="m"),
        "loaded_at": pd.Timestamp.now("UTC").tz_localize(None),
    })
    payments_df.to_sql("payments", engine, schema="raw", if_exists="append", index=False)

    # PostgreSQL UTC saati ile tam hizalama (raw.orders ile birebir tutarlı)
    with engine.begin() as conn:
        conn.execute(text("UPDATE raw.payments SET loaded_at = CURRENT_TIMESTAMP;"))


def execute_etl_and_collect_metrics(engine):
    """raw -> staging -> ods -> dwh -> dm dönüşümlerini çalıştırır ve 11 hedef için metrik toplar."""
    measured_at = datetime.now(UTC).replace(tzinfo=None)

    etl_sql = """
    TRUNCATE TABLE quality.quarantine_records;

    INSERT INTO quality.quarantine_records (source_table, record_key, rejection_reason, raw_payload)
    SELECT 'raw.orders',
           COALESCE(o.order_id::text, 'NULL_PK'),
           CASE
               WHEN o.order_id IS NULL THEN 'MISSING_PRIMARY_KEY'
               WHEN o.amount < 0 THEN 'NEGATIVE_ORDER_AMOUNT'
               ELSE 'INVALID_DOMAIN_RULE'
           END,
           row_to_json(o)::text
    FROM raw.orders o
    WHERE o.order_id IS NULL OR o.amount < 0;

    TRUNCATE TABLE staging.stg_orders;
    INSERT INTO staging.stg_orders (order_id, customer_id, order_date, status, amount, loaded_at)
    SELECT order_id, customer_id, order_date::date, status, amount, loaded_at
    FROM raw.orders
    WHERE order_id IS NOT NULL AND COALESCE(amount, 0) >= 0;

    TRUNCATE TABLE staging.stg_payments;
    INSERT INTO staging.stg_payments (payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at)
    SELECT payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at
    FROM raw.payments
    WHERE payment_id IS NOT NULL AND COALESCE(paid_amount, 0) >= 0;

    TRUNCATE TABLE ods.customers;
    INSERT INTO ods.customers (customer_id, customer_name, email, created_at, ods_loaded_at)
    SELECT DISTINCT ON (customer_id) customer_id, customer_name, email, created_at, CURRENT_TIMESTAMP
    FROM raw.customers WHERE customer_id IS NOT NULL ORDER BY customer_id;

    TRUNCATE TABLE ods.orders;
    INSERT INTO ods.orders (order_id, customer_id, order_date, status, amount, loaded_at)
    SELECT DISTINCT ON (order_id) order_id, customer_id, order_date, status, amount, loaded_at
    FROM staging.stg_orders ORDER BY order_id, loaded_at DESC;

    TRUNCATE TABLE ods.payments;
    INSERT INTO ods.payments (payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at)
    SELECT DISTINCT ON (payment_id) payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at
    FROM staging.stg_payments ORDER BY payment_id, loaded_at DESC;

    TRUNCATE TABLE dwh.dim_customers RESTART IDENTITY;
    INSERT INTO dwh.dim_customers (customer_id, customer_name, email, created_at)
    SELECT customer_id, customer_name, email, created_at FROM ods.customers;

    TRUNCATE TABLE dwh.fact_sales;
    INSERT INTO dwh.fact_sales (
        order_id, customer_id, order_date, order_status, order_amount,
        payment_method, payment_status, paid_amount, is_valid_customer
    )
    SELECT
        o.order_id, o.customer_id, o.order_date, o.status, o.amount,
        COALESCE(p.payment_method, 'UNKNOWN'),
        COALESCE(p.payment_status, 'UNPAID'),
        COALESCE(p.paid_amount, 0),
        (o.customer_id IS NULL OR c.customer_id IS NOT NULL)
    FROM ods.orders o
    LEFT JOIN ods.payments p ON p.order_id = o.order_id
    LEFT JOIN ods.customers c ON c.customer_id = o.customer_id;

    TRUNCATE TABLE dwh.sales_daily;
    INSERT INTO dwh.sales_daily (sales_date, order_count, customer_count, gross_amount)
    SELECT order_date, COUNT(order_id), COUNT(DISTINCT customer_id), SUM(order_amount)
    FROM dwh.fact_sales GROUP BY order_date;

    TRUNCATE TABLE dm.customer_kpi_mart;
    INSERT INTO dm.customer_kpi_mart (
        customer_id, total_orders, completed_payments, total_revenue, avg_order_value, last_order_date
    )
    SELECT
        customer_id, COUNT(order_id),
        COUNT(*) FILTER (WHERE payment_status = 'PAID'),
        COALESCE(SUM(order_amount), 0),
        ROUND(COALESCE(AVG(order_amount), 0), 2),
        MAX(order_date)
    FROM dwh.fact_sales WHERE customer_id IS NOT NULL GROUP BY customer_id;

    TRUNCATE TABLE dm.layer_reconciliation_mart;
    INSERT INTO dm.layer_reconciliation_mart (
        raw_order_count, ods_order_count, dwh_fact_count, quarantined_count,
        ods_total_amount, dwh_total_amount, amount_diff, reconciliation_status
    )
    SELECT
        (SELECT COUNT(*) FROM raw.orders),
        (SELECT COUNT(*) FROM ods.orders),
        (SELECT COUNT(*) FROM dwh.fact_sales),
        (SELECT COUNT(*) FROM quality.quarantine_records),
        COALESCE((SELECT SUM(amount) FROM ods.orders), 0),
        COALESCE((SELECT SUM(order_amount) FROM dwh.fact_sales), 0),
        COALESCE((SELECT SUM(amount) FROM ods.orders), 0) - COALESCE((SELECT SUM(order_amount) FROM dwh.fact_sales), 0),
        CASE
            WHEN (SELECT COUNT(*) FROM quality.quarantine_records) > 0 THEN 'QUARANTINED_DIFF'
            WHEN (SELECT COUNT(*) FROM ods.orders) <> (SELECT COUNT(*) FROM dwh.fact_sales) THEN 'MISMATCH'
            ELSE 'MATCHED'
        END;
    """

    freshness_utc_expr = (
        "GREATEST(0, COALESCE(EXTRACT(EPOCH FROM "
        "(CURRENT_TIMESTAMP - (MAX(loaded_at) AT TIME ZONE 'UTC'))) / 60.0, 0))"
    )
    targets = [
        ("raw", "orders", None, "order_id",
         "customer_id IS NULL OR order_date IS NULL OR status IS NULL OR amount IS NULL",
         freshness_utc_expr,
         "0",
         "ROUND(COALESCE((COUNT(*) FILTER (WHERE order_id IS NULL OR amount < 0))::numeric / NULLIF(COUNT(*), 0), 0), 4)"),
        ("raw", "orders", "customer_id", "order_id",
         "customer_id IS NULL",
         freshness_utc_expr,
         "0", "0"),
        ("raw", "payments", None, "payment_id",
         "order_id IS NULL OR payment_method IS NULL OR paid_amount IS NULL",
         freshness_utc_expr,
         "0",
         "ROUND(COALESCE((COUNT(*) FILTER (WHERE payment_id IS NULL OR paid_amount < 0))::numeric / NULLIF(COUNT(*), 0), 0), 4)"),
        ("ods", "customers", None, "customer_id", "customer_name IS NULL OR email IS NULL", "0", "0", "0"),
        ("ods", "orders", None, "order_id",
         "customer_id IS NULL OR order_date IS NULL OR status IS NULL OR amount IS NULL",
         freshness_utc_expr,
         "0", "0"),
        ("ods", "orders", "customer_id", "order_id",
         "customer_id IS NULL",
         freshness_utc_expr,
         "0", "0"),
        ("ods", "payments", None, "payment_id", "order_id IS NULL OR paid_amount IS NULL",
         freshness_utc_expr, "0", "0"),
        ("dwh", "fact_sales", None, "order_id",
         "customer_id IS NULL OR order_amount IS NULL", "0",
         "ROUND(COALESCE((COUNT(*) FILTER (WHERE is_valid_customer = FALSE))::numeric / NULLIF(COUNT(*), 0), 0), 4)",
         "0"),
        ("dwh", "sales_daily", None, "sales_date", "order_count IS NULL OR gross_amount IS NULL", "0", "0", "0"),
        ("dm", "customer_kpi_mart", None, "customer_id", "total_orders IS NULL OR total_revenue IS NULL", "0", "0", "0"),
        ("dm", "layer_reconciliation_mart", None, "checked_at", "reconciliation_status IS NULL", "0", "0", "0"),
    ]

    with engine.begin() as conn:
        conn.execute(text(etl_sql))
        for schema, table, col_name, pk_col, null_expr, fresh_expr, orphan_expr, rule_expr in targets:
            schema_hash = conn.execute(
                text("""
                    SELECT md5(string_agg(column_name || ':' || data_type, ',' ORDER BY ordinal_position))
                    FROM information_schema.columns
                    WHERE table_schema = :schema AND table_name = :table
                """),
                {"schema": schema, "table": table},
            ).scalar()

            m = conn.execute(
                text(f"""
                    SELECT
                        COUNT(*) AS row_count,
                        ROUND(COALESCE((COUNT(*) FILTER (WHERE {null_expr}))::numeric / NULLIF(COUNT(*), 0), 0), 4) AS null_ratio,
                        ROUND(COALESCE((COUNT(*) - COUNT(DISTINCT {pk_col}))::numeric / NULLIF(COUNT(*), 0), 0), 4) AS duplicate_ratio,
                        ROUND(({fresh_expr})::numeric, 2) AS freshness_delay_minutes,
                        ({orphan_expr})::numeric AS orphan_ratio,
                        ({rule_expr})::numeric AS rule_violation_ratio
                    FROM {schema}.{table}
                """)
            ).mappings().one()

            conn.execute(
                text("""
                    INSERT INTO quality.data_quality_metrics (
                        measured_at, layer_name, table_name, column_name,
                        row_count, null_ratio, duplicate_ratio, freshness_delay_minutes,
                        orphan_ratio, rule_violation_ratio, schema_hash
                    )
                    VALUES (
                        :measured_at, :layer_name, :table_name, :column_name,
                        :row_count, :null_ratio, :duplicate_ratio, :freshness_delay_minutes,
                        :orphan_ratio, :rule_violation_ratio, :schema_hash
                    )
                """),
                {
                    "measured_at": measured_at,
                    "layer_name": schema,
                    "table_name": table,
                    "column_name": col_name,
                    "row_count": m["row_count"],
                    "null_ratio": m["null_ratio"],
                    "duplicate_ratio": m["duplicate_ratio"],
                    "freshness_delay_minutes": m["freshness_delay_minutes"],
                    "orphan_ratio": m["orphan_ratio"],
                    "rule_violation_ratio": m["rule_violation_ratio"],
                    "schema_hash": schema_hash,
                },
            )


def get_snapshot(engine) -> tuple[pd.DataFrame, dict]:
    """Katman metriklerini, RCA sonuçlarını ve mutabakat/karantina özetini döndürür."""
    df = pd.read_sql(
        text("""
            WITH latest_m AS (
                SELECT * FROM quality.data_quality_metrics
                WHERE measured_at = (SELECT MAX(measured_at) FROM quality.data_quality_metrics)
            )
            SELECT m.layer_name || '.' || m.table_name AS full_table,
                   COALESCE(m.column_name, '-') AS column_name,
                   m.row_count,
                   m.null_ratio,
                   m.duplicate_ratio,
                   m.freshness_delay_minutes AS delay_min,
                   m.orphan_ratio,
                   m.rule_violation_ratio AS rule_viol,
                   LEFT(m.schema_hash, 8) AS hash_8,
                   COALESCE(r.anomaly_score, 0.05) AS score,
                   COALESCE(r.predicted_root_cause, 'HEALTHY') AS status_or_cause
            FROM latest_m m
            LEFT JOIN quality.rca_reports r
              ON r.full_table = (m.layer_name || '.' || m.table_name)
             AND r.column_name = COALESCE(m.column_name, '-')
             AND r.measured_at = m.measured_at
            ORDER BY CASE m.layer_name
                WHEN 'raw' THEN 1 WHEN 'ods' THEN 2 WHEN 'dwh' THEN 3 WHEN 'dm' THEN 4
            END, full_table, column_name
        """),
        engine,
    )
    with engine.connect() as conn:
        recon = dict(conn.execute(text("SELECT * FROM dm.layer_reconciliation_mart LIMIT 1")).mappings().one())
    return df, recon


class ScenarioHarness:
    """Her test senaryosu için BEFORE ve AFTER durumlarını yöneten yardımcı sınıf."""

    def __init__(self, engine):
        self.engine = engine
        reset_dwh_to_clean_baseline(engine)
        execute_etl_and_collect_metrics(engine)
        run_rca(db_uri=DB_URI)
        self.before_df, self.before_recon = get_snapshot(engine)

    def run_pipeline_and_record(
        self,
        scenario_id: str,
        scenario_name: str,
        description: str,
        injected_fault: str,
        expected_outcome: str,
        passed: bool = True,
    ) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
        execute_etl_and_collect_metrics(self.engine)
        rca_df = run_rca(db_uri=DB_URI)
        after_df, after_recon = get_snapshot(self.engine)

        actual_summary = (
            "Aktif anomali yok (Tüm katmanlar HEALTHY)"
            if rca_df.empty
            else "; ".join(
                f"{r['full_table']}({r['column_name']}) -> {r['predicted_root_cause']} [Skor:{r['anomaly_score']}]"
                for _, r in rca_df.iterrows()
            )
        )
        rca_text = (
            "Tüm katmanlar sağlıklı; karantina ve mutabakat sapması yok."
            if rca_df.empty
            else " | ".join(rca_df["ai_explanation"].unique().tolist())
        )

        with self.engine.begin() as conn:
            conn.execute(text("DELETE FROM quality.test_execution_logs WHERE scenario_id = :sid"), {"sid": scenario_id})
            conn.execute(
                text("""
                    INSERT INTO quality.test_execution_logs (
                        scenario_id, scenario_name, description, injected_fault,
                        expected_outcome, actual_outcome, passed,
                        before_snapshot, after_snapshot, rca_summary
                    )
                    VALUES (
                        :scenario_id, :scenario_name, :description, :injected_fault,
                        :expected_outcome, :actual_outcome, :passed,
                        CAST(:before_snapshot AS jsonb), CAST(:after_snapshot AS jsonb), :rca_summary
                    )
                """),
                {
                    "scenario_id": scenario_id,
                    "scenario_name": scenario_name,
                    "description": description,
                    "injected_fault": injected_fault,
                    "expected_outcome": expected_outcome,
                    "actual_outcome": actual_summary,
                    "passed": passed,
                    "before_snapshot": json.dumps(self.before_df.to_dict(orient="records"), default=str),
                    "after_snapshot": json.dumps(after_df.to_dict(orient="records"), default=str),
                    "rca_summary": rca_text,
                },
            )

        SCENARIO_REPORTS.append({
            "id": scenario_id,
            "name": scenario_name,
            "description": description,
            "injected_fault": injected_fault,
            "expected_outcome": expected_outcome,
            "actual_outcome": actual_summary,
            "before_recon": self.before_recon,
            "after_recon": after_recon,
            "rca_summary": rca_text,
            "before_df": self.before_df,
            "after_df": after_df,
        })
        return rca_df, after_df, after_recon


@pytest.fixture
def harness(db_engine):
    return ScenarioHarness(db_engine)


def pytest_sessionfinish(session, exitstatus):
    """Test koşusu bittiğinde çalıştırılan tüm senaryoların BEFORE/AFTER Markdown raporunu üretir."""
    if not SCENARIO_REPORTS:
        return

    lines = [
        "# Kurumsal Veri Ambarı (6 Şema) — Gerçek Hayat Kaos ve Veri Kalitesi Test Raporu",
        f"**Rapor Oluşturma Tarihi:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        "**Mimari:** PostgreSQL (`raw -> staging -> ods -> dwh -> dm -> quality`) • Pytest • Isolation Forest • Gaussian Naive Bayes",
        "\n---\n",
    ]
    for item in sorted(SCENARIO_REPORTS, key=lambda x: x["id"]):
        lines.extend([
            f"## {item['id']}: {item['name']}",
            f"- **Senaryo Açıklaması:** {item['description']}",
            f"- **Enjekte Edilen Arıza:** `{item['injected_fault']}`",
            f"- **Beklenen Sonuç:** {item['expected_outcome']}",
            f"- **Gerçekleşen Sonuç:** {item['actual_outcome']}",
            f"- **Mutabakat & Karantina (Önce → Sonra):** `{item['before_recon']['reconciliation_status']}` (Karantina: `{item['before_recon']['quarantined_count']}`) → `{item['after_recon']['reconciliation_status']}` (Karantina: `{item['after_recon']['quarantined_count']}`)",
            f"- **Teknik Kök Neden Açıklaması:** {item['rca_summary']}\n",
            "### Test Öncesi Katman Durumu (BEFORE)",
            item["before_df"].to_markdown(index=False),
            "\n### Test Sonrası Katman Durumu (AFTER)",
            item["after_df"].to_markdown(index=False),
            "\n---\n",
        ])

    reports_dir = PROJECT_ROOT / "reports"
    reports_dir.mkdir(exist_ok=True)
    (reports_dir / "test_scenarios_report.md").write_text("\n".join(lines), encoding="utf-8")