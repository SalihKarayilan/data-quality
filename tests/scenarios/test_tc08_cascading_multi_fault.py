from datetime import datetime

from sqlalchemy import text


def test_tc08_cascading_multi_fault_isolation(harness):
    """TC-08: Aynı ETL döngüsünde 3 farklı katmanda oluşan 3 ayrı arızanın eşzamanlı ayrıştırılmasını test eder."""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    with harness.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO raw.payments (payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, loaded_at)
            SELECT payment_id, order_id, payment_method, payment_status, paid_amount, paid_at, CURRENT_TIMESTAMP
            FROM raw.payments TABLESAMPLE SYSTEM (85);

            INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
            SELECT 960000 + gs, 15 + (gs % 900), CURRENT_DATE, 'COMPLETED', -199.90, CURRENT_TIMESTAMP
            FROM generate_series(1, 4000) AS gs;

            INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
            SELECT 970000 + gs, 999100 + (gs % 30), CURRENT_DATE, 'COMPLETED', 410.00, CURRENT_TIMESTAMP
            FROM generate_series(1, 6000) AS gs;

            INSERT INTO quality.injected_incidents (incident_id, incident_type, injected_at, affected_table, expected_root_cause)
            VALUES
                (:i1, 'DUPLICATE_ROWS', CURRENT_TIMESTAMP, 'raw.payments', 'PIPELINE_RETRY_ERROR'),
                (:i2, 'NEGATIVE_ORDER_AMOUNT', CURRENT_TIMESTAMP, 'raw.orders', 'BUSINESS_RULE_VIOLATION'),
                (:i3, 'ORPHAN_CUSTOMER_FK', CURRENT_TIMESTAMP, 'dwh.fact_sales', 'REFERENTIAL_INTEGRITY_ERROR');
        """), {"i1": f"INC-C1-{ts}", "i2": f"INC-C2-{ts}", "i3": f"INC-C3-{ts}"})

    rca_df, _, _ = harness.run_pipeline_and_record(
        scenario_id="TC-08",
        scenario_name="Bileşik Kriz Senaryosu (Cascading Multi-Fault)",
        description="Aynı ETL döngüsünde ödeme tablosunda retry duplicate, sipariş tablosunda negatif tutar (karantina) ve yıldız şemada yetim müşteri hatasının eşzamanlı ayrıştırılmasını test eder.",
        injected_fault="raw.payments duplicate + raw.orders negatif tutar + dwh.fact_sales yetim müşteri",
        expected_outcome="PIPELINE_RETRY_ERROR, BUSINESS_RULE_VIOLATION ve REFERENTIAL_INTEGRITY_ERROR eşzamanlı tespiti",
    )

    expected = {"PIPELINE_RETRY_ERROR", "BUSINESS_RULE_VIOLATION", "REFERENTIAL_INTEGRITY_ERROR"}
    assert expected.issubset(set(rca_df["predicted_root_cause"]))
