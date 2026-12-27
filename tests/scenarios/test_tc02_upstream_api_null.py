from datetime import datetime

from sqlalchemy import text


def test_tc02_upstream_api_null_spike(harness):
    """TC-02: Üst kaynak API'den gelen NULL sıçramasının raw -> ods -> dwh boyunca yakalanmasını test eder."""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    with harness.engine.begin() as conn:
        conn.execute(text("""
            UPDATE raw.orders
            SET customer_id = NULL, amount = NULL
            WHERE order_id IN (SELECT order_id FROM raw.orders TABLESAMPLE SYSTEM (8));

            INSERT INTO quality.injected_incidents (incident_id, incident_type, injected_at, affected_table, expected_root_cause)
            VALUES
                (:i1, 'NULL_SPIKE', CURRENT_TIMESTAMP, 'raw.orders', 'UPSTREAM_API_FAILURE'),
                (:i2, 'NULL_SPIKE', CURRENT_TIMESTAMP, 'ods.orders', 'UPSTREAM_API_FAILURE'),
                (:i3, 'NULL_SPIKE', CURRENT_TIMESTAMP, 'dwh.fact_sales', 'UPSTREAM_API_FAILURE');
        """), {"i1": f"INC-NULL-R-{ts}", "i2": f"INC-NULL-O-{ts}", "i3": f"INC-NULL-D-{ts}"})

    rca_df, _, _ = harness.run_pipeline_and_record(
        scenario_id="TC-02",
        scenario_name="Üst Kaynak API Eksik Veri Sıçraması (NULL Spike)",
        description="Kaynak sipariş servisinin versiyon geçişinde customer_id ve amount alanlarını %8 oranında NULL dönmesi ve hatanın katmanlara yayılmasını test eder.",
        injected_fault="raw.orders kayıtlarının %8'inde customer_id ve amount NULL yapıldı",
        expected_outcome="raw.orders, ods.orders ve dwh.fact_sales için UPSTREAM_API_FAILURE",
    )

    assert "UPSTREAM_API_FAILURE" in set(rca_df["predicted_root_cause"])
    assert {"raw.orders", "ods.orders", "dwh.fact_sales"}.issubset(set(rca_df["full_table"]))
    raw_causes = set(rca_df.loc[rca_df["full_table"] == "raw.orders", "predicted_root_cause"])
    assert raw_causes == {"UPSTREAM_API_FAILURE"}, f"raw.orders yanlış sınıflandırıldı: {raw_causes}"
