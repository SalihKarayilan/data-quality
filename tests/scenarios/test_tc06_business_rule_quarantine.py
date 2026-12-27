from datetime import datetime

from sqlalchemy import text


def test_tc06_business_rule_violation_and_quarantine(harness):
    """TC-06: Negatif tutarlı ve NULL PK kayıtların karantinaya alınmasını ve BUSINESS_RULE_VIOLATION tespitini test eder."""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    with harness.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
            SELECT 950000 + gs, 10 + (gs % 900), CURRENT_DATE, 'COMPLETED', -250.00, CURRENT_TIMESTAMP
            FROM generate_series(1, 4500) AS gs;

            INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
            SELECT NULL, 10 + (gs % 900), CURRENT_DATE, 'COMPLETED', 150.00, CURRENT_TIMESTAMP
            FROM generate_series(1, 500) AS gs;

            INSERT INTO quality.injected_incidents (incident_id, incident_type, injected_at, affected_table, expected_root_cause)
            VALUES (:i1, 'NEGATIVE_AMOUNT_AND_NULL_PK', CURRENT_TIMESTAMP, 'raw.orders', 'BUSINESS_RULE_VIOLATION');
        """), {"i1": f"INC-RUL-R-{ts}"})

    rca_df, _, after_recon = harness.run_pipeline_and_record(
        scenario_id="TC-06",
        scenario_name="İş Kuralı İhlali & Karantina Yönlendirmesi",
        description="Negatif tutarlı (-250 TL) ve NULL birincil anahtarlı 5.000 hatalı siparişin staging aşamasında engellenip quality.quarantine_records tablosuna alınmasını doğrular.",
        injected_fault="raw.orders içine 4.500 negatif tutarlı + 500 NULL PK kayıt eklendi",
        expected_outcome="raw.orders -> BUSINESS_RULE_VIOLATION, 5.000 kayıt karantinada",
    )

    assert "BUSINESS_RULE_VIOLATION" in set(rca_df["predicted_root_cause"])
    assert after_recon["quarantined_count"] == 5000
    assert after_recon["reconciliation_status"] == "QUARANTINED_DIFF"
