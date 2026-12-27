from datetime import datetime

from sqlalchemy import text


def test_tc03_pipeline_retry_duplicate_spike(harness):
    """TC-03: Hatalı ETL retry sonrası raw katmanında mükerrer kayıt yakalanmasını ve ODS tekilleştirmesini test eder."""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    with harness.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
            SELECT order_id, customer_id, order_date, status, amount, CURRENT_TIMESTAMP
            FROM raw.orders TABLESAMPLE SYSTEM (85);

            INSERT INTO raw.payments (payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at)
            SELECT payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, CURRENT_TIMESTAMP
            FROM raw.payments TABLESAMPLE SYSTEM (85);

            INSERT INTO quality.injected_incidents (incident_id, incident_type, injected_at, affected_table, expected_root_cause)
            VALUES
                (:i1, 'DUPLICATE_ROWS', CURRENT_TIMESTAMP, 'raw.orders', 'PIPELINE_RETRY_ERROR'),
                (:i2, 'DUPLICATE_ROWS', CURRENT_TIMESTAMP, 'raw.payments', 'PIPELINE_RETRY_ERROR');
        """), {"i1": f"INC-DUP-O-{ts}", "i2": f"INC-DUP-P-{ts}"})

    rca_df, after_df, _ = harness.run_pipeline_and_record(
        scenario_id="TC-03",
        scenario_name="Hatalı ETL Retry & İdempotency İhlali (Duplicate Spike)",
        description="Airflow görev retry mekanizmasının TRUNCATE yapmadan tekrar çalışması sonucu raw.orders ve raw.payments üzerinde mükerrer kayıt oluşmasını, ODS katmanının ise veriyi tekilleştirmesini test eder.",
        injected_fault="raw.orders ve raw.payments tablolarına %85 örnekleme ile mükerrer satır eklendi",
        expected_outcome="raw.orders ve raw.payments -> PIPELINE_RETRY_ERROR; ods.orders duplicate_ratio = 0",
    )

    assert "PIPELINE_RETRY_ERROR" in set(rca_df["predicted_root_cause"])
    ods_dup = after_df.loc[after_df["full_table"] == "ods.orders", "duplicate_ratio"].iloc[0]
    assert float(ods_dup) == 0.0
