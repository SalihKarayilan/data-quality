def test_tc01_recovery_and_zero_false_positives(harness):
    """TC-01: Arıza temizliği sonrası 6 katmanlı DWH'nin 0 anomali ve MATCHED mutabakat verdiğini doğrular."""
    assert harness.before_df["status_or_cause"].eq("HEALTHY").all()

    rca_df, after_df, after_recon = harness.run_pipeline_and_record(
        scenario_id="TC-01",
        scenario_name="Sağlıklı Baseline & İyileştirme (Recovery) Testi",
        description="Tüm bozulmalar temizlendikten sonra ETL ve ML modellerinin yanlış alarm (False Positive) üretmeden tüm katmanları HEALTHY raporlamasını doğrular.",
        injected_fault="Müdahale yok (76.731 temiz sipariş ve ödeme kaydı)",
        expected_outcome="Aktif anomali = 0, mutabakat = MATCHED, karantina = 0",
    )

    assert rca_df.empty
    assert after_recon["reconciliation_status"] == "MATCHED"
    assert after_recon["quarantined_count"] == 0
    assert (after_df["delay_min"] >= 0).all(), f"Negatif gecikme tespit edildi: {after_df[['full_table', 'delay_min']]}"
