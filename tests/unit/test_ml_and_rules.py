import sys
from pathlib import Path
from unittest.mock import MagicMock, patch
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(PROJECT_ROOT / "src"))

from root_cause_analysis import (
    NB_FEATURES,
    attach_gemini_explanations,
    detect_active_anomalies,
    train_root_cause_classifier,
)


def test_isolation_forest_healthy_baseline_zero_false_positives():
    """Sağlıklı baseline metriklerinde yanlış alarm (False Positive) üretilmediğini doğrular."""
    ts = pd.Timestamp("2026-11-26 21:00:00")
    df = pd.DataFrame([
        {
            "measured_at": ts, "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 153962.0, "null_ratio": 0.0095, "duplicate_ratio": 0.5016,
            "freshness_delay_minutes": 1.0, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0, "schema_hash": "h1",
        },
        {
            "measured_at": ts, "layer_name": "dwh", "table_name": "sales_daily", "column_name": "-",
            "row_count": 90.0, "null_ratio": 0.0, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.0, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0, "schema_hash": "h2",
        },
    ])
    assert detect_active_anomalies(df).empty


def test_naive_bayes_all_six_classes():
    """Gaussian Naive Bayes sınıflandırıcısının 6 kök neden sınıfını eksiksiz ayırdığını test eder."""
    clf = train_root_cause_classifier()
    samples = pd.DataFrame([
        {"row_count_ratio": 1.00, "null_ratio": 0.009, "duplicate_ratio": 0.00, "freshness_delay_minutes": 1.0, "orphan_ratio": 0.00, "rule_violation_ratio": 0.00},
        {"row_count_ratio": 1.00, "null_ratio": 0.085, "duplicate_ratio": 0.00, "freshness_delay_minutes": 2.0, "orphan_ratio": 0.00, "rule_violation_ratio": 0.00},
        {"row_count_ratio": 1.85, "null_ratio": 0.010, "duplicate_ratio": 0.46, "freshness_delay_minutes": 2.0, "orphan_ratio": 0.00, "rule_violation_ratio": 0.00},
        {"row_count_ratio": 0.65, "null_ratio": 0.009, "duplicate_ratio": 0.00, "freshness_delay_minutes": 75.0, "orphan_ratio": 0.00, "rule_violation_ratio": 0.00},
        {"row_count_ratio": 1.05, "null_ratio": 0.009, "duplicate_ratio": 0.00, "freshness_delay_minutes": 2.0, "orphan_ratio": 0.08, "rule_violation_ratio": 0.00},
        {"row_count_ratio": 1.05, "null_ratio": 0.010, "duplicate_ratio": 0.00, "freshness_delay_minutes": 2.0, "orphan_ratio": 0.00, "rule_violation_ratio": 0.06},
    ])
    expected = [
        "HEALTHY",
        "UPSTREAM_API_FAILURE",
        "PIPELINE_RETRY_ERROR",
        "SOURCE_INGESTION_DELAY",
        "REFERENTIAL_INTEGRITY_ERROR",
        "BUSINESS_RULE_VIOLATION",
    ]
    assert clf.predict(samples[NB_FEATURES]).tolist() == expected


def test_gemini_api_503_fallback(monkeypatch):
    """Gemini API 503 hatası verdiğinde kural tabanlı Türkçe açıklamaya sorunsuz geçildiğini test eder."""
    monkeypatch.setenv("GEMINI_API_KEY", "dummy_key")
    mock_client = MagicMock()
    mock_client.models.generate_content.side_effect = RuntimeError("503 UNAVAILABLE")

    anomalies = pd.DataFrame([{
        "full_table": "dwh.fact_sales", "anomaly_score": -0.25,
        "predicted_root_cause": "REFERENTIAL_INTEGRITY_ERROR", "confidence": 1.0,
        "row_count": 82731, "null_ratio": 0.009, "duplicate_ratio": 0.0,
        "freshness_delay_minutes": 0.0, "orphan_ratio": 0.072, "rule_violation_ratio": 0.0,
    }])
    with patch("root_cause_analysis.genai.Client", return_value=mock_client):
        res = attach_gemini_explanations(anomalies)
    assert "yetim kayıtlar" in res.iloc[0]