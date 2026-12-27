from datetime import datetime

from sqlalchemy import text


def test_tc05_referential_integrity_orphan_fk(harness):
    """TC-05: Yıldız şema olgu tablosunda (dwh.fact_sales) boyut karşılığı olmayan yetim kayıtları yakalar."""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    with harness.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO raw.orders (order_id, customer_id, order_date, status, amount, loaded_at)
            SELECT 900000 + gs, 999000 + (gs % 50), CURRENT_DATE, 'COMPLETED', 320.00, CURRENT_TIMESTAMP
            FROM generate_series(1, 6000) AS gs;

            INSERT INTO quality.injected_incidents (incident_id, incident_type, injected_at, affected_table, expected_root_cause)
            VALUES (:i1, 'ORPHAN_CUSTOMER_FK', CURRENT_TIMESTAMP, 'dwh.fact_sales', 'REFERENTIAL_INTEGRITY_ERROR');
        """), {"i1": f"INC-ORP-D-{ts}"})

    rca_df, _, _ = harness.run_pipeline_and_record(
        scenario_id="TC-05",
        scenario_name="Yıldız Şema Referans Bütünlüğü / Yetim Kayıt (Orphan FK)",
        description="CRM müşteri tablosu (dim_customers) henüz güncellenmeden gelen 6.000 yeni müşteri siparişinin dwh.fact_sales üzerinde yetim kayıt oluşturmasını yakalar.",
        injected_fault="raw.orders içine dim_customers karşılığı olmayan 6.000 yetim sipariş eklendi",
        expected_outcome="dwh.fact_sales için REFERENTIAL_INTEGRITY_ERROR tespiti",
    )

    assert "REFERENTIAL_INTEGRITY_ERROR" in set(rca_df["predicted_root_cause"])
    assert "dwh.fact_sales" in set(rca_df["full_table"])
