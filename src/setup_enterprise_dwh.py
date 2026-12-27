import os
from pathlib import Path

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv(override=True)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_URI = os.getenv("DB_URI", "postgresql+psycopg2://datauser:datapass@localhost:5433/enterprise_dwh")


def get_table_columns(engine, schema: str, table: str) -> list[tuple[str, str]]:
    """Belirtilen tablonun sütun adlarını ve PostgreSQL veri tiplerini döndürür."""
    query = text("""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = :schema AND table_name = :table
        ORDER BY ordinal_position
    """)
    with engine.connect() as conn:
        return [(row[0], row[1]) for row in conn.execute(query, {"schema": schema, "table": table})]


def ensure_raw_seed_data(engine):
    """raw.customers ve raw.products tabloları boşsa CSV kaynaklarından yükler."""
    for table_name, csv_name in [("customers", "customers.csv"), ("products", "products.csv")]:
        with engine.connect() as conn:
            exists = conn.execute(
                text("""
                    SELECT EXISTS (
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = 'raw' AND table_name = :t
                    )
                """),
                {"t": table_name},
            ).scalar()
            row_cnt = conn.execute(text(f"SELECT COUNT(*) FROM raw.{table_name}")).scalar() if exists else 0

        if not exists or row_cnt == 0:
            csv_path = PROJECT_ROOT / "data" / "generated" / csv_name
            df = pd.read_csv(csv_path)
            df.to_sql(table_name, engine, schema="raw", if_exists="replace", index=False)
            print(f"-> raw.{table_name} CSV'den yüklendi ({len(df)} satır).")


def setup_schemas_and_tables(engine):
    """Tüm kurumsal DWH şemalarını, yıldız şema tablolarını ve kalite yapılarını kurar."""
    ensure_raw_seed_data(engine)

    cust_cols = get_table_columns(engine, "raw", "customers")
    prod_cols = get_table_columns(engine, "raw", "products")
    order_cols_dict = dict(get_table_columns(engine, "raw", "orders"))

    order_id_type = order_cols_dict.get("order_id", "bigint")
    customer_id_type = order_cols_dict.get("customer_id", "bigint")

    cust_pk = cust_cols[0][0]
    prod_pk = prod_cols[0][0]
    cust_col_defs = ", ".join(f"{c} {t}" for c, t in cust_cols)
    prod_col_defs = ", ".join(f"{c} {t}" for c, t in prod_cols)
    cust_col_names = ", ".join(c for c, _ in cust_cols)
    prod_col_names = ", ".join(c for c, _ in prod_cols)

    ddl_statements = f"""
    CREATE SCHEMA IF NOT EXISTS staging;
    CREATE SCHEMA IF NOT EXISTS ods;
    CREATE SCHEMA IF NOT EXISTS dwh;
    CREATE SCHEMA IF NOT EXISTS dm;
    CREATE SCHEMA IF NOT EXISTS quality;

    -- 1. RAW: Ödeme Geçidi (Payment Gateway) Ham Tablosu
    DROP TABLE IF EXISTS raw.payments CASCADE;
    CREATE TABLE raw.payments (
        payment_id VARCHAR(50),
        order_id {order_id_type},
        payment_method VARCHAR(30),
        payment_status VARCHAR(20),
        paid_amount NUMERIC(12, 2),
        paid_at TIMESTAMP,
        loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    -- 2. STAGING: Temizlenmiş Ara Katman Tabloları
    DROP TABLE IF EXISTS staging.stg_orders CASCADE;
    CREATE TABLE staging.stg_orders (
        order_id {order_id_type},
        customer_id {customer_id_type},
        order_date DATE,
        status VARCHAR(30),
        amount NUMERIC(12, 2),
        loaded_at TIMESTAMP
    );

    DROP TABLE IF EXISTS staging.stg_payments CASCADE;
    CREATE TABLE staging.stg_payments (
        payment_id VARCHAR(50),
        order_id {order_id_type},
        payment_method VARCHAR(30),
        payment_status VARCHAR(20),
        paid_amount NUMERIC(12, 2),
        paid_at TIMESTAMP,
        loaded_at TIMESTAMP
    );

    -- 3. ODS: Tekilleştirilmiş Operasyonel Tablolar
    DROP TABLE IF EXISTS ods.customers CASCADE;
    CREATE TABLE ods.customers (
        {cust_col_defs},
        ods_loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    DROP TABLE IF EXISTS ods.products CASCADE;
    CREATE TABLE ods.products (
        {prod_col_defs},
        ods_loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    DROP TABLE IF EXISTS ods.payments CASCADE;
    CREATE TABLE ods.payments (
        payment_id VARCHAR(50) PRIMARY KEY,
        order_id {order_id_type},
        payment_method VARCHAR(30),
        payment_status VARCHAR(20),
        paid_amount NUMERIC(12, 2),
        paid_at TIMESTAMP,
        loaded_at TIMESTAMP
    );

    -- 4. DWH: Yıldız Şema (Star Schema) Boyut ve Olgu Tabloları
    DROP TABLE IF EXISTS dwh.dim_customers CASCADE;
    CREATE TABLE dwh.dim_customers (
        customer_sk SERIAL PRIMARY KEY,
        {cust_col_defs},
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    DROP TABLE IF EXISTS dwh.dim_products CASCADE;
    CREATE TABLE dwh.dim_products (
        product_sk SERIAL PRIMARY KEY,
        {prod_col_defs},
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    DROP TABLE IF EXISTS dwh.fact_sales CASCADE;
    CREATE TABLE dwh.fact_sales (
        order_id {order_id_type} PRIMARY KEY,
        customer_id {customer_id_type},
        order_date DATE,
        order_status VARCHAR(30),
        order_amount NUMERIC(12, 2),
        payment_method VARCHAR(30),
        payment_status VARCHAR(20),
        paid_amount NUMERIC(12, 2),
        is_valid_customer BOOLEAN,
        dwh_loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    -- 5. DM (Data Mart): Yönetici Özetleri ve Katmanlar Arası Mutabakat
    DROP TABLE IF EXISTS dm.customer_kpi_mart CASCADE;
    CREATE TABLE dm.customer_kpi_mart (
        customer_id {customer_id_type} PRIMARY KEY,
        total_orders INT,
        completed_payments INT,
        total_revenue NUMERIC(14, 2),
        avg_order_value NUMERIC(12, 2),
        last_order_date DATE,
        refreshed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS dm.layer_reconciliation_mart (
        checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        raw_order_count INT,
        ods_order_count INT,
        dwh_fact_count INT,
        quarantined_count INT,
        ods_total_amount NUMERIC(14, 2),
        dwh_total_amount NUMERIC(14, 2),
        amount_diff NUMERIC(14, 2),
        reconciliation_status VARCHAR(20)
    );

    -- 6. QUALITY: Karantina Tablosu ve Yeni Kalite Metrik Sütunları
    CREATE TABLE IF NOT EXISTS quality.quarantine_records (
        id SERIAL PRIMARY KEY,
        quarantined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        source_table VARCHAR(100),
        record_key VARCHAR(100),
        rejection_reason TEXT,
        raw_payload TEXT
    );

    ALTER TABLE quality.data_quality_metrics
        ADD COLUMN IF NOT EXISTS orphan_ratio NUMERIC DEFAULT 0,
        ADD COLUMN IF NOT EXISTS rule_violation_ratio NUMERIC DEFAULT 0;
    """

    with engine.begin() as conn:
        conn.execute(text(ddl_statements))

    # raw.orders kayıtları için ilişkili raw.payments verisi üret
    orders_df = pd.read_sql(
        text("SELECT DISTINCT ON (order_id) order_id, amount, order_date FROM raw.orders WHERE order_id IS NOT NULL"),
        engine,
    )
    rng = np.random.default_rng(seed=42)
    methods = rng.choice(["CREDIT_CARD", "EFT_HAVALE", "DIGITAL_WALLET"], size=len(orders_df), p=[0.65, 0.20, 0.15])
    statuses = rng.choice(["PAID", "FAILED"], size=len(orders_df), p=[0.96, 0.04])

    payments_df = pd.DataFrame({
        "payment_id": [f"PAY-{i:07d}" for i in range(1, len(orders_df) + 1)],
        "order_id": orders_df["order_id"],
        "payment_method": methods,
        "payment_status": statuses,
        "paid_amount": pd.to_numeric(orders_df["amount"], errors="coerce").fillna(0.0),
        "paid_at": pd.to_datetime(orders_df["order_date"]) + pd.to_timedelta(rng.integers(1, 15, size=len(orders_df)), unit="m"),
        "loaded_at": pd.Timestamp.now("UTC").tz_localize(None),
    })
    payments_df.to_sql("payments", engine, schema="raw", if_exists="append", index=False)

    # PostgreSQL UTC saati ile tam hizalama (raw.orders ile birebir tutarlı)
    with engine.begin() as conn:
        conn.execute(text("UPDATE raw.payments SET loaded_at = CURRENT_TIMESTAMP;"))

    print(f"-> raw.payments tablosu oluşturuldu ve {len(payments_df)} ödeme kaydı yüklendi.")

    # İlk uçtan uca yüklemeyi (raw -> staging -> ods -> dwh -> dm) çalıştır
    populate_all_layers_sql = f"""
    TRUNCATE TABLE quality.quarantine_records;

    -- İş kuralı ihlali olan (negatif tutar veya NULL order_id) kayıtları karantinaya al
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

    -- STAGING yüklemesi (kurallardan geçen temiz kayıtlar)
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

    -- ODS yüklemesi (tekilleştirme)
    TRUNCATE TABLE ods.customers;
    INSERT INTO ods.customers ({cust_col_names}, ods_loaded_at)
    SELECT DISTINCT ON ({cust_pk}) {cust_col_names}, CURRENT_TIMESTAMP
    FROM raw.customers
    WHERE {cust_pk} IS NOT NULL
    ORDER BY {cust_pk};

    TRUNCATE TABLE ods.products;
    INSERT INTO ods.products ({prod_col_names}, ods_loaded_at)
    SELECT DISTINCT ON ({prod_pk}) {prod_col_names}, CURRENT_TIMESTAMP
    FROM raw.products
    WHERE {prod_pk} IS NOT NULL
    ORDER BY {prod_pk};

    TRUNCATE TABLE ods.orders;
    INSERT INTO ods.orders (order_id, customer_id, order_date, status, amount, loaded_at)
    SELECT DISTINCT ON (order_id) order_id, customer_id, order_date, status, amount, loaded_at
    FROM staging.stg_orders
    ORDER BY order_id, loaded_at DESC;

    TRUNCATE TABLE ods.payments;
    INSERT INTO ods.payments (payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at)
    SELECT DISTINCT ON (payment_id) payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at
    FROM staging.stg_payments
    ORDER BY payment_id, loaded_at DESC;

    -- DWH Yıldız Şema yüklemesi
    TRUNCATE TABLE dwh.dim_customers RESTART IDENTITY;
    INSERT INTO dwh.dim_customers ({cust_col_names})
    SELECT {cust_col_names} FROM ods.customers;

    TRUNCATE TABLE dwh.dim_products RESTART IDENTITY;
    INSERT INTO dwh.dim_products ({prod_col_names})
    SELECT {prod_col_names} FROM ods.products;

    TRUNCATE TABLE dwh.fact_sales;
    INSERT INTO dwh.fact_sales (
        order_id, customer_id, order_date, order_status, order_amount,
        payment_method, payment_status, paid_amount, is_valid_customer
    )
    SELECT
        o.order_id,
        o.customer_id,
        o.order_date,
        o.status,
        o.amount,
        COALESCE(p.payment_method, 'UNKNOWN'),
        COALESCE(p.payment_status, 'UNPAID'),
        COALESCE(p.paid_amount, 0),
        (c.{cust_pk} IS NOT NULL) AS is_valid_customer
    FROM ods.orders o
    LEFT JOIN ods.payments p ON p.order_id = o.order_id
    LEFT JOIN ods.customers c ON c.{cust_pk}::text = o.customer_id::text;

    TRUNCATE TABLE dwh.sales_daily;
    INSERT INTO dwh.sales_daily (sales_date, order_count, customer_count, gross_amount)
    SELECT order_date, COUNT(order_id), COUNT(DISTINCT customer_id), SUM(order_amount)
    FROM dwh.fact_sales
    GROUP BY order_date;

    -- DM (Data Mart) yüklemesi
    TRUNCATE TABLE dm.customer_kpi_mart;
    INSERT INTO dm.customer_kpi_mart (
        customer_id, total_orders, completed_payments, total_revenue, avg_order_value, last_order_date
    )
    SELECT
        customer_id,
        COUNT(order_id) AS total_orders,
        COUNT(*) FILTER (WHERE payment_status = 'PAID') AS completed_payments,
        COALESCE(SUM(order_amount), 0) AS total_revenue,
        ROUND(COALESCE(AVG(order_amount), 0), 2) AS avg_order_value,
        MAX(order_date) AS last_order_date
    FROM dwh.fact_sales
    WHERE customer_id IS NOT NULL
    GROUP BY customer_id;
    """

    with engine.begin() as conn:
        conn.execute(text(populate_all_layers_sql))

    # Tüm şemalardaki tablo satır sayılarını raporla
    summary_query = text("""
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema IN ('raw', 'staging', 'ods', 'dwh', 'dm', 'quality')
        ORDER BY CASE table_schema
            WHEN 'raw' THEN 1
            WHEN 'staging' THEN 2
            WHEN 'ods' THEN 3
            WHEN 'dwh' THEN 4
            WHEN 'dm' THEN 5
            WHEN 'quality' THEN 6
        END, table_name
    """)
    rows = []
    with engine.connect() as conn:
        for schema, tbl in conn.execute(summary_query):
            cnt = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{tbl}")).scalar()
            rows.append({"Şema": schema, "Tablo": tbl, "Kayıt Sayısı": cnt})

    print("\n=== KURUMSAL VERİ AMBARI (6 ŞEMA) TABLO ENVANTERİ ===")
    print(pd.DataFrame(rows).to_string(index=False))


if __name__ == "__main__":
    db_engine = create_engine(DB_URI)
    setup_schemas_and_tables(db_engine)