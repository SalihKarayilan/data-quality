"""Streamlit paneli ve demo senaryoları için operasyonel veri ambarı yardımcıları."""

from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import text

from root_cause_analysis import run_rca

PROJECT_ROOT = Path(__file__).resolve().parent.parent

FRESHNESS_UTC_EXPR = (
    "GREATEST(0, COALESCE(EXTRACT(EPOCH FROM "
    "(CURRENT_TIMESTAMP - (MAX(loaded_at) AT TIME ZONE 'UTC'))) / 60.0, 0))"
)

ETL_SQL = """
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

METRIC_TARGETS = [
    (
        "raw", "orders", None, "order_id",
        "customer_id IS NULL OR order_date IS NULL OR status IS NULL OR amount IS NULL",
        FRESHNESS_UTC_EXPR,
        "0",
        "ROUND(COALESCE((COUNT(*) FILTER (WHERE order_id IS NULL OR amount < 0))::numeric / NULLIF(COUNT(*), 0), 0), 4)",
    ),
    ("raw", "orders", "customer_id", "order_id", "customer_id IS NULL", FRESHNESS_UTC_EXPR, "0", "0"),
    (
        "raw", "payments", None, "payment_id",
        "order_id IS NULL OR payment_method IS NULL OR paid_amount IS NULL",
        FRESHNESS_UTC_EXPR,
        "0",
        "ROUND(COALESCE((COUNT(*) FILTER (WHERE payment_id IS NULL OR paid_amount < 0))::numeric / NULLIF(COUNT(*), 0), 0), 4)",
    ),
    ("ods", "customers", None, "customer_id", "customer_name IS NULL OR email IS NULL", "0", "0", "0"),
    (
        "ods", "orders", None, "order_id",
        "customer_id IS NULL OR order_date IS NULL OR status IS NULL OR amount IS NULL",
        FRESHNESS_UTC_EXPR, "0", "0",
    ),
    ("ods", "orders", "customer_id", "order_id", "customer_id IS NULL", FRESHNESS_UTC_EXPR, "0", "0"),
    ("ods", "payments", None, "payment_id", "order_id IS NULL OR paid_amount IS NULL", FRESHNESS_UTC_EXPR, "0", "0"),
    (
        "dwh", "fact_sales", None, "order_id",
        "customer_id IS NULL OR order_amount IS NULL", "0",
        "ROUND(COALESCE((COUNT(*) FILTER (WHERE is_valid_customer = FALSE))::numeric / NULLIF(COUNT(*), 0), 0), 4)",
        "0",
    ),
    ("dwh", "sales_daily", None, "sales_date", "order_count IS NULL OR gross_amount IS NULL", "0", "0", "0"),
    ("dm", "customer_kpi_mart", None, "customer_id", "total_orders IS NULL OR total_revenue IS NULL", "0", "0", "0"),
    ("dm", "layer_reconciliation_mart", None, "checked_at", "reconciliation_status IS NULL", "0", "0", "0"),
]

DEMO_FAULT_SCENARIOS = {
    "NULL Spike — Üst Kaynak API Arızası (TC-02)": "NULL_SPIKE",
    "Mükerrer Yükleme — ETL Retry İhlali (TC-03)": "DUPLICATE_RETRY",
    "Negatif Tutar & NULL PK — Karantina (TC-06)": "BUSINESS_RULE",
    "Yetim Müşteri Kaydı — Orphan FK (TC-05)": "ORPHAN_FK",
    "Kaynak Gecikmesi & Hacim Düşüşü (TC-04)": "SOURCE_DELAY",
}


def run_etl_and_metrics(engine) -> datetime:
    """6 şemalı ETL dönüşümlerini çalıştırır ve kalite metriklerini kaydeder."""
    measured_at = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(text(ETL_SQL))
        for schema, table, col_name, pk_col, null_expr, fresh_expr, orphan_expr, rule_expr in METRIC_TARGETS:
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
    return measured_at


def reset_system_to_healthy(engine, db_uri: str) -> str:
    """Veri ambarını sentetik CSV kaynağından temiz baseline durumuna döndürür ve ETL+RCA koşar."""
    orders_csv = PROJECT_ROOT / "data" / "generated" / "orders.csv"
    if not orders_csv.exists():
        raise FileNotFoundError(f"Sentetik veri dosyası bulunamadı: {orders_csv}")

    orders_df = pd.read_csv(orders_csv)
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE raw.orders DROP COLUMN IF EXISTS campaign_code;"))
        conn.execute(text("""
            TRUNCATE TABLE raw.orders, raw.payments,
                           quality.injected_incidents, quality.quarantine_records;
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
        "payment_method": rng.choice(
            ["CREDIT_CARD", "EFT_HAVALE", "DIGITAL_WALLET"], size=len(clean_orders), p=[0.65, 0.20, 0.15]
        ),
        "payment_status": rng.choice(["PAID", "FAILED"], size=len(clean_orders), p=[0.96, 0.04]),
        "paid_amount": pd.to_numeric(clean_orders["amount"], errors="coerce").fillna(0.0),
        "paid_at": pd.to_datetime(clean_orders["order_date"])
        + pd.to_timedelta(rng.integers(1, 15, size=len(clean_orders)), unit="m"),
        "loaded_at": pd.Timestamp.now("UTC").tz_localize(None),
    })
    payments_df.to_sql("payments", engine, schema="raw", if_exists="append", index=False)

    run_etl_and_metrics(engine)
    run_rca(db_uri=db_uri)
    return "Sistem temiz baseline durumuna sıfırlandı, ETL ve RCA çalıştırıldı (HEALTHY / MATCHED)."


def inject_demo_fault_and_analyze(engine, db_uri: str, fault_code: str) -> str:
    """Seçilen demo arızasını enjekte eder, ETL ve RCA adımlarını uçtan uca yürütür."""
    ts = datetime.now(UTC).strftime("%Y%m%d%H%M%S")
    with engine.begin() as conn:
        if fault_code == "NULL_SPIKE":
            conn.execute(
                text("""
                    UPDATE raw.orders
                    SET customer_id = NULL, amount = NULL
                    WHERE order_id IN (SELECT order_id FROM raw.orders TABLESAMPLE SYSTEM (8));

                    INSERT INTO quality.injected_incidents
                        (incident_id, incident_type, injected_at, affected_table, expected_root_cause, description)
                    VALUES
                        (:i1, 'NULL_SPIKE', CURRENT_TIMESTAMP, 'raw.orders', 'UPSTREAM_API_FAILURE', 'Demo: %8 NULL sıçraması'),
                        (:i2, 'NULL_SPIKE', CURRENT_TIMESTAMP, 'ods.orders', 'UPSTREAM_API_FAILURE', 'Demo: %8 NULL sıçraması'),
                        (:i3, 'NULL_SPIKE', CURRENT_TIMESTAMP, 'dwh.fact_sales', 'UPSTREAM_API_FAILURE', 'Demo: %8 NULL sıçraması');
                """),
                {"i1": f"DEMO-NULL-R-{ts}", "i2": f"DEMO-NULL-O-{ts}", "i3": f"DEMO-NULL-D-{ts}"},
            )
            msg = "%8 NULL sıçraması enjekte edildi (UPSTREAM_API_FAILURE)."
        elif fault_code == "DUPLICATE_RETRY":
            conn.execute(
                text("""
                    INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
                    SELECT order_id, customer_id, order_date, status, amount, CURRENT_TIMESTAMP
                    FROM raw.orders TABLESAMPLE SYSTEM (80);

                    INSERT INTO quality.injected_incidents
                        (incident_id, incident_type, injected_at, affected_table, expected_root_cause, description)
                    VALUES
                        (:i1, 'DUPLICATE_ROWS', CURRENT_TIMESTAMP, 'raw.orders', 'PIPELINE_RETRY_ERROR', 'Demo: %80 mükerrer kayıt');
                """),
                {"i1": f"DEMO-DUP-{ts}"},
            )
            msg = "raw.orders tablosuna %80 mükerrer kayıt eklendi (PIPELINE_RETRY_ERROR)."
        elif fault_code == "BUSINESS_RULE":
            conn.execute(
                text("""
                    INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
                    SELECT 950000 + gs, 10 + (gs % 900), CURRENT_DATE, 'COMPLETED', -250.00, CURRENT_TIMESTAMP
                    FROM generate_series(1, 4500) AS gs;

                    INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
                    SELECT NULL, 10 + (gs % 900), CURRENT_DATE, 'COMPLETED', 150.00, CURRENT_TIMESTAMP
                    FROM generate_series(1, 500) AS gs;

                    INSERT INTO quality.injected_incidents
                        (incident_id, incident_type, injected_at, affected_table, expected_root_cause, description)
                    VALUES
                        (:i1, 'NEGATIVE_AMOUNT_AND_NULL_PK', CURRENT_TIMESTAMP, 'raw.orders', 'BUSINESS_RULE_VIOLATION', 'Demo: 5000 karantina kaydı');
                """),
                {"i1": f"DEMO-RUL-{ts}"},
            )
            msg = "4.500 negatif tutar + 500 NULL PK kaydı eklendi (BUSINESS_RULE_VIOLATION & Karantina)."
        elif fault_code == "ORPHAN_FK":
            conn.execute(
                text("""
                    INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
                    SELECT 900000 + gs, 999000 + (gs % 50), CURRENT_DATE, 'COMPLETED', 320.00, CURRENT_TIMESTAMP
                    FROM generate_series(1, 6000) AS gs;

                    INSERT INTO quality.injected_incidents
                        (incident_id, incident_type, injected_at, affected_table, expected_root_cause, description)
                    VALUES
                        (:i1, 'ORPHAN_CUSTOMER_FK', CURRENT_TIMESTAMP, 'dwh.fact_sales', 'REFERENTIAL_INTEGRITY_ERROR', 'Demo: 6000 yetim kayıt');
                """),
                {"i1": f"DEMO-ORP-{ts}"},
            )
            msg = "6.000 yetim müşteri siparişi eklendi (REFERENTIAL_INTEGRITY_ERROR)."
        elif fault_code == "SOURCE_DELAY":
            conn.execute(
                text("""
                    DELETE FROM raw.orders
                    WHERE order_id IN (SELECT order_id FROM raw.orders TABLESAMPLE SYSTEM (35));

                    UPDATE raw.orders
                    SET loaded_at = CURRENT_TIMESTAMP - INTERVAL '75 minutes';

                    INSERT INTO quality.injected_incidents
                        (incident_id, incident_type, injected_at, affected_table, expected_root_cause, description)
                    VALUES
                        (:i1, 'FRESHNESS_AND_VOLUME_DROP', CURRENT_TIMESTAMP, 'raw.orders', 'SOURCE_INGESTION_DELAY', 'Demo: 75 dk gecikme + %35 hacim düşüşü'),
                        (:i2, 'FRESHNESS_AND_VOLUME_DROP', CURRENT_TIMESTAMP, 'ods.orders', 'SOURCE_INGESTION_DELAY', 'Demo: 75 dk gecikme + %35 hacim düşüşü');
                """),
                {"i1": f"DEMO-DLY-R-{ts}", "i2": f"DEMO-DLY-O-{ts}"},
            )
            msg = "%35 hacim düşüşü ve 75 dk gecikme enjekte edildi (SOURCE_INGESTION_DELAY)."
        else:
            raise ValueError(f"Bilinmeyen demo arıza kodu: {fault_code}")

    run_etl_and_metrics(engine)
    rca_df = run_rca(db_uri=db_uri)
    return f"{msg} Tespit edilen aktif anomali sayısı: {len(rca_df)}."
