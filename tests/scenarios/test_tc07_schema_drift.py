from datetime import datetime

from sqlalchemy import text


def test_tc07_ddl_schema_drift_detection(harness):
    """TC-07: Kaynak tabloya habersiz sütun eklendiğinde MD5 schema_hash değişiminin yakalanmasını test eder."""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    with harness.engine.begin() as conn:
        conn.execute(text("ALTER TABLE raw.orders ADD COLUMN IF NOT EXISTS campaign_code VARCHAR(30) DEFAULT 'NONE';"))
        conn.execute(text("""
            INSERT INTO quality.injected_incidents (incident_id, incident_type, injected_at, affected_table, expected_root_cause)
            VALUES (:i1, 'DDL_SCHEMA_CHANGE', CURRENT_TIMESTAMP, 'raw.orders', 'SCHEMA_DRIFT');
        """), {"i1": f"INC-DDL-R-{ts}"})

    rca_df, _, _ = harness.run_pipeline_and_record(
        scenario_id="TC-07",
        scenario_name="Üst Sistem Habersiz DDL / Şema Kayması (Schema Drift)",
        description="Kaynak veritabanı ekibinin haber vermeden raw.orders tablosuna campaign_code sütunu eklemesi durumunda MD5 schema_hash karşılaştırmasının sapmayı yakalamasını test eder.",
        injected_fault="ALTER TABLE raw.orders ADD COLUMN campaign_code VARCHAR(30)",
        expected_outcome="raw.orders için schema_hash değişimi ve SCHEMA_DRIFT tespiti",
    )

    assert "SCHEMA_DRIFT" in set(rca_df["predicted_root_cause"])
