from datetime import datetime

from sqlalchemy import text


def test_tc04_source_ingestion_delay(harness):
    """TC-04: Kaynak ERP/CDC gecikmesi (75 dk) ve hacim düşüşünün (%35) yakalanmasını test eder."""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    with harness.engine.begin() as conn:
        conn.execute(text("""
            DELETE FROM raw.orders
            WHERE order_id IN (SELECT order_id FROM raw.orders TABLESAMPLE SYSTEM (35));

            UPDATE raw.orders
            SET loaded_at = CURRENT_TIMESTAMP - INTERVAL '75 minutes';

            INSERT INTO quality.injected_incidents (incident_id, incident_type, injected_at, affected_table, expected_root_cause)
            VALUES
                (:i1, 'FRESHNESS_AND_VOLUME_DROP', CURRENT_TIMESTAMP, 'raw.orders', 'SOURCE_INGESTION_DELAY'),
                (:i2, 'FRESHNESS_AND_VOLUME_DROP', CURRENT_TIMESTAMP, 'ods.orders', 'SOURCE_INGESTION_DELAY');
        """), {"i1": f"INC-DLY-R-{ts}", "i2": f"INC-DLY-O-{ts}"})

    rca_df, _, _ = harness.run_pipeline_and_record(
        scenario_id="TC-04",
        scenario_name="Kaynak Sistem Gecikmesi ve Hacim Düşüşü",
        description="Kaynak ERP/CDC akışındaki tıkanıklık nedeniyle verinin 75 dakika geç gelmesi ve beklenen sipariş hacminin %35 altında kalması senaryosunu test eder.",
        injected_fault="raw.orders hacmi %35 silindi ve loaded_at 75 dakika geriye çekildi",
        expected_outcome="raw.orders ve ods.orders için SOURCE_INGESTION_DELAY tespiti",
    )

    assert "SOURCE_INGESTION_DELAY" in set(rca_df["predicted_root_cause"])
