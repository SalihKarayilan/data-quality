import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.append(str(SRC_DIR))

load_dotenv(PROJECT_ROOT / ".env", override=True)

DEFAULT_DB_URI = "postgresql+psycopg2://datauser:datapass@data-quality-project-postgres-1:5432/enterprise_dwh"


def _resolve_db_uri() -> str:
    uri = os.getenv("DB_URI", DEFAULT_DB_URI).strip()
    if Path("/.dockerenv").exists():
        uri = uri.replace("@localhost:5433", "@data-quality-project-postgres-1:5432")
        uri = uri.replace("@127.0.0.1:5433", "@data-quality-project-postgres-1:5432")
        uri = uri.replace("@host.docker.internal:5433", "@data-quality-project-postgres-1:5432")
    return uri


def _get_engine():
    return create_engine(_resolve_db_uri())


def run_staging_and_quarantine():
    engine = _get_engine()
    sql = """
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
    """
    with engine.begin() as conn:
        conn.execute(text(sql))


def run_ods_and_dwh():
    engine = _get_engine()
    sql = """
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
    """
    with engine.begin() as conn:
        conn.execute(text(sql))


def run_dm_and_reconciliation():
    engine = _get_engine()
    sql = """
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
    with engine.begin() as conn:
        conn.execute(text(sql))


def collect_quality_metrics():
    engine = _get_engine()
    measured_at = datetime.utcnow()
    targets = [
        ("raw", "orders", None, "order_id",
         "customer_id IS NULL OR order_date IS NULL OR status IS NULL OR amount IS NULL",
         "COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX(loaded_at))) / 60.0, 0)",
         "0",
         "ROUND(COALESCE((COUNT(*) FILTER (WHERE order_id IS NULL OR amount < 0))::numeric / NULLIF(COUNT(*), 0), 0), 4)"),
        ("raw", "orders", "customer_id", "order_id",
         "customer_id IS NULL",
         "COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX(loaded_at))) / 60.0, 0)",
         "0", "0"),
        ("raw", "payments", None, "payment_id",
         "order_id IS NULL OR payment_method IS NULL OR paid_amount IS NULL",
         "COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX(loaded_at))) / 60.0, 0)",
         "0",
         "ROUND(COALESCE((COUNT(*) FILTER (WHERE payment_id IS NULL OR paid_amount < 0))::numeric / NULLIF(COUNT(*), 0), 0), 4)"),
        ("ods", "customers", None, "customer_id", "customer_name IS NULL OR email IS NULL", "0", "0", "0"),
        ("ods", "orders", None, "order_id",
         "customer_id IS NULL OR order_date IS NULL OR status IS NULL OR amount IS NULL",
         "COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX(loaded_at))) / 60.0, 0)",
         "0", "0"),
        ("ods", "orders", "customer_id", "order_id",
         "customer_id IS NULL",
         "COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX(loaded_at))) / 60.0, 0)",
         "0", "0"),
        ("ods", "payments", None, "payment_id", "order_id IS NULL OR paid_amount IS NULL",
         "COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX(loaded_at))) / 60.0, 0)", "0", "0"),
        ("dwh", "fact_sales", None, "order_id",
         "customer_id IS NULL OR order_amount IS NULL", "0",
         "ROUND(COALESCE((COUNT(*) FILTER (WHERE is_valid_customer = FALSE))::numeric / NULLIF(COUNT(*), 0), 0), 4)",
         "0"),
        ("dwh", "sales_daily", None, "sales_date", "order_count IS NULL OR gross_amount IS NULL", "0", "0", "0"),
        ("dm", "customer_kpi_mart", None, "customer_id", "total_orders IS NULL OR total_revenue IS NULL", "0", "0", "0"),
        ("dm", "layer_reconciliation_mart", None, "checked_at", "reconciliation_status IS NULL", "0", "0", "0"),
    ]

    with engine.begin() as conn:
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


def run_root_cause_analysis_task():
    from root_cause_analysis import run_rca
    run_rca(db_uri=_resolve_db_uri())


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="main_etl_pipeline",
    default_args=default_args,
    description="6 şemalı veri ambarı ETL, mutabakat, kalite metrikleri ve ML kök neden analizi DAG'i",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dwh", "data-quality", "rca", "postgresql"],
) as dag:
    t_staging = PythonOperator(
        task_id="staging_and_quarantine",
        python_callable=run_staging_and_quarantine,
    )
    t_ods_dwh = PythonOperator(
        task_id="ods_and_dwh_transform",
        python_callable=run_ods_and_dwh,
    )
    t_dm_recon = PythonOperator(
        task_id="dm_and_reconciliation",
        python_callable=run_dm_and_reconciliation,
    )
    t_metrics = PythonOperator(
        task_id="collect_quality_metrics",
        python_callable=collect_quality_metrics,
    )
    t_rca = PythonOperator(
        task_id="root_cause_analysis",
        python_callable=run_root_cause_analysis_task,
    )

    t_staging >> t_ods_dwh >> t_dm_recon >> t_metrics >> t_rca