"""Model Değerlendirme, Gecikme Ölçümü, Ablation ve Baseline Kıyaslama Betiği (İP-4).

Bu betik aşağıdaki akademik ve analitik çıktıları üretir:
1. 8 kaos senaryosu (TC-01..TC-08) ve genişletilmiş sentetik değerlendirme kümesi üzerinde
   Precision, Recall, F1-Score ve Confusion Matrix.
2. Ablation & Baseline kıyaslaması: Kural Tabanlı Baseline (Rule-Only), Yalnızca
   Isolation Forest (IF-Only) ve Önerilen Hibrit (IF + NB + Deterministik Kural)
   yaklaşımlarının Doğruluk, İkili F1, False Positive (FPR) ve False Negative (FNR) analizi.
3. Isolation Forest + Naive Bayes çıkarım süresi, canlı Gemini API yanıt süresi
   ve 503 fallback geçiş süresinin ölçümü.
4. Tez/rapor kullanımına hazır 300 DPI PNG grafikleri (`reports/figures/*.png`).
"""

import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (
    accuracy_score,
    classification_report,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
)

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    HAS_MATPLOTLIB = True
except ImportError:
    HAS_MATPLOTLIB = False

SRC_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SRC_DIR.parent
if str(SRC_DIR) not in sys.path:
    sys.path.append(str(SRC_DIR))

from root_cause_analysis import (
    BASELINE_PROFILES,
    NB_FEATURES,
    apply_deterministic_rules,
    attach_gemini_explanations,
    detect_active_anomalies,
    train_root_cause_classifier,
)

load_dotenv(PROJECT_ROOT / ".env", override=True)

IF_FEATURES = [
    "row_count",
    "null_ratio",
    "duplicate_ratio",
    "freshness_delay_minutes",
    "orphan_ratio",
    "rule_violation_ratio",
]

CLASSES = [
    "HEALTHY",
    "UPSTREAM_API_FAILURE",
    "PIPELINE_RETRY_ERROR",
    "SOURCE_INGESTION_DELAY",
    "REFERENTIAL_INTEGRITY_ERROR",
    "BUSINESS_RULE_VIOLATION",
    "SCHEMA_DRIFT",
]

SHORT_CLASS_LABELS = {
    "HEALTHY": "HLTH",
    "UPSTREAM_API_FAILURE": "API_NULL",
    "PIPELINE_RETRY_ERROR": "RETRY",
    "SOURCE_INGESTION_DELAY": "DELAY",
    "REFERENTIAL_INTEGRITY_ERROR": "ORPHAN",
    "BUSINESS_RULE_VIOLATION": "BIZ_RULE",
    "SCHEMA_DRIFT": "SCHEMA",
}


def build_chaos_scenario_cases() -> pd.DataFrame:
    """TC-01 – TC-08 kaos senaryolarının tablo düzeyindeki beklenen değerlendirme örneklerini üretir."""
    rows = [
        # TC-01: Sağlıklı baseline
        {
            "case_id": "TC-01-raw.orders", "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 76731.0, "null_ratio": 0.0095, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.12, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "HEALTHY",
        },
        {
            "case_id": "TC-01-raw.payments", "layer_name": "raw", "table_name": "payments", "column_name": "-",
            "row_count": 76731.0, "null_ratio": 0.0, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.10, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_pay", "expected_hash": "hash_pay", "true_label": "HEALTHY",
        },
        # TC-02: Üst kaynak API NULL sıçraması (%8)
        {
            "case_id": "TC-02-raw.orders", "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 76731.0, "null_ratio": 0.0902, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.08, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "UPSTREAM_API_FAILURE",
        },
        {
            "case_id": "TC-02-ods.orders", "layer_name": "ods", "table_name": "orders", "column_name": "-",
            "row_count": 76731.0, "null_ratio": 0.0902, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.08, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "UPSTREAM_API_FAILURE",
        },
        {
            "case_id": "TC-02-dwh.fact_sales", "layer_name": "dwh", "table_name": "fact_sales", "column_name": "-",
            "row_count": 76731.0, "null_ratio": 0.0902, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.0, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_fact", "expected_hash": "hash_fact", "true_label": "UPSTREAM_API_FAILURE",
        },
        # TC-03: Hatalı ETL Retry (Duplicate Spike)
        {
            "case_id": "TC-03-raw.orders", "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 141434.0, "null_ratio": 0.0095, "duplicate_ratio": 0.4575,
            "freshness_delay_minutes": 0.05, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "PIPELINE_RETRY_ERROR",
        },
        {
            "case_id": "TC-03-raw.payments", "layer_name": "raw", "table_name": "payments", "column_name": "-",
            "row_count": 143027.0, "null_ratio": 0.0, "duplicate_ratio": 0.4635,
            "freshness_delay_minutes": 0.05, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_pay", "expected_hash": "hash_pay", "true_label": "PIPELINE_RETRY_ERROR",
        },
        # TC-04: Kaynak sistem gecikmesi ve hacim düşüşü
        {
            "case_id": "TC-04-raw.orders", "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 50048.0, "null_ratio": 0.0095, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 75.0, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "SOURCE_INGESTION_DELAY",
        },
        {
            "case_id": "TC-04-ods.orders", "layer_name": "ods", "table_name": "orders", "column_name": "-",
            "row_count": 50048.0, "null_ratio": 0.0095, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 75.0, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "SOURCE_INGESTION_DELAY",
        },
        # TC-05: Yıldız şema yetim müşteri FK
        {
            "case_id": "TC-05-dwh.fact_sales", "layer_name": "dwh", "table_name": "fact_sales", "column_name": "-",
            "row_count": 82731.0, "null_ratio": 0.0093, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.0, "orphan_ratio": 0.0725, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_fact", "expected_hash": "hash_fact", "true_label": "REFERENTIAL_INTEGRITY_ERROR",
        },
        # TC-06: İş kuralı ihlali ve karantina
        {
            "case_id": "TC-06-raw.orders", "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 81731.0, "null_ratio": 0.0094, "duplicate_ratio": 0.0061,
            "freshness_delay_minutes": 0.05, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0612,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "BUSINESS_RULE_VIOLATION",
        },
        # TC-07: Şema kayması (DDL drift)
        {
            "case_id": "TC-07-raw.orders", "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 76731.0, "null_ratio": 0.0095, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.08, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_drift_v2", "expected_hash": "hash_base", "true_label": "SCHEMA_DRIFT",
        },
        # TC-08: Bileşik kriz (3 katmanda eşzamanlı arıza)
        {
            "case_id": "TC-08-raw.payments", "layer_name": "raw", "table_name": "payments", "column_name": "-",
            "row_count": 141551.0, "null_ratio": 0.0, "duplicate_ratio": 0.4579,
            "freshness_delay_minutes": 0.05, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_pay", "expected_hash": "hash_pay", "true_label": "PIPELINE_RETRY_ERROR",
        },
        {
            "case_id": "TC-08-raw.orders", "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 86731.0, "null_ratio": 0.0088, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.05, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0461,
            "schema_hash": "hash_base", "expected_hash": "hash_base", "true_label": "BUSINESS_RULE_VIOLATION",
        },
        {
            "case_id": "TC-08-dwh.fact_sales", "layer_name": "dwh", "table_name": "fact_sales", "column_name": "-",
            "row_count": 82731.0, "null_ratio": 0.0093, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.0, "orphan_ratio": 0.0725, "rule_violation_ratio": 0.0,
            "schema_hash": "hash_fact", "expected_hash": "hash_fact", "true_label": "REFERENTIAL_INTEGRITY_ERROR",
        },
    ]
    return pd.DataFrame(rows)


def build_synthetic_benchmark_dataset(n_per_class: int = 80, seed: int = 2026) -> pd.DataFrame:
    """Sınır vakaları ve gerçekçi gürültü içeren genişletilmiş sentetik test kümesi üretir."""
    rng = np.random.default_rng(seed=seed)
    base_rows = BASELINE_PROFILES[("raw", "orders")]["rows"]
    base_null = BASELINE_PROFILES[("raw", "orders")]["null"]
    records = []

    def add_sample(
        row_ratio: float,
        null_r: float,
        dup_r: float,
        delay: float,
        orphan_r: float,
        rule_r: float,
        schema_drift: bool,
        label: str,
    ):
        records.append({
            "layer_name": "raw",
            "table_name": "orders",
            "column_name": "-",
            "row_count": max(1.0, round(base_rows * row_ratio)),
            "null_ratio": max(0.0, round(null_r, 4)),
            "duplicate_ratio": max(0.0, round(dup_r, 4)),
            "freshness_delay_minutes": max(0.0, round(delay, 2)),
            "orphan_ratio": max(0.0, round(orphan_r, 4)),
            "rule_violation_ratio": max(0.0, round(rule_r, 4)),
            "schema_hash": "hash_drifted" if schema_drift else "hash_base",
            "expected_hash": "hash_base",
            "true_label": label,
        })

    # 1. HEALTHY (hafif doğal dalgalanma ve nadiren 2-12 dk arası operasyonel gecikme içerir)
    for i in range(n_per_class):
        row_r = float(np.clip(rng.normal(1.0, 0.015), 0.94, 1.06))
        null_r = float(np.clip(rng.normal(base_null, 0.0025), 0.0, 0.018))
        delay = float(rng.uniform(0.0, 2.5) if i % 6 != 0 else rng.uniform(3.0, 12.0))
        add_sample(row_r, null_r, 0.0, delay, 0.0, 0.0, False, "HEALTHY")

    # 2. UPSTREAM_API_FAILURE (%2.5-%22 NULL sıçraması — sınır vakaları dahil)
    for i in range(n_per_class):
        row_r = float(np.clip(rng.normal(1.0, 0.04), 0.88, 1.12))
        null_r = float(rng.uniform(0.032, 0.042) if i % 5 == 0 else np.clip(rng.normal(0.09, 0.035), 0.042, 0.25))
        delay = float(rng.uniform(0.0, 6.0))
        add_sample(row_r, null_r, 0.0, delay, 0.0, 0.0, False, "UPSTREAM_API_FAILURE")

    # 3. PIPELINE_RETRY_ERROR (mükerrer kayıt + hacim artışı, %10-%65 duplicate)
    for i in range(n_per_class):
        if i % 5 == 0:
            dup_r = float(rng.uniform(0.10, 0.16))
            row_r = float(rng.uniform(1.12, 1.28))
        else:
            dup_r = float(np.clip(rng.normal(0.40, 0.12), 0.18, 0.65))
            row_r = float(np.clip(1.0 / max(0.35, 1.0 - dup_r), 1.35, 2.40))
        null_r = float(np.clip(rng.normal(base_null, 0.003), 0.0, 0.02))
        delay = float(rng.uniform(0.0, 5.0))
        add_sample(row_r, null_r, dup_r, delay, 0.0, 0.0, False, "PIPELINE_RETRY_ERROR")

    # 4. SOURCE_INGESTION_DELAY (gecikme + hacim düşüşü, sınır vakaları 18-30 dk dahil)
    for i in range(n_per_class):
        if i % 5 == 0:
            delay = float(rng.uniform(18.0, 29.0))
            row_r = float(rng.uniform(0.72, 0.82))
        else:
            delay = float(np.clip(rng.normal(70.0, 20.0), 32.0, 140.0))
            row_r = float(np.clip(rng.normal(0.65, 0.12), 0.35, 0.88))
        null_r = float(np.clip(rng.normal(base_null, 0.003), 0.0, 0.02))
        add_sample(row_r, null_r, 0.0, delay, 0.0, 0.0, False, "SOURCE_INGESTION_DELAY")

    # 5. REFERENTIAL_INTEGRITY_ERROR (yetim müşteri FK)
    for _ in range(n_per_class):
        row_r = float(np.clip(rng.normal(1.06, 0.04), 0.98, 1.20))
        orphan_r = float(np.clip(rng.normal(0.07, 0.03), 0.015, 0.25))
        add_sample(row_r, base_null, 0.0, 0.5, orphan_r, 0.0, False, "REFERENTIAL_INTEGRITY_ERROR")

    # 6. BUSINESS_RULE_VIOLATION (negatif tutar / NULL PK)
    for _ in range(n_per_class):
        row_r = float(np.clip(rng.normal(1.06, 0.04), 0.98, 1.20))
        rule_r = float(np.clip(rng.normal(0.06, 0.025), 0.015, 0.20))
        add_sample(row_r, base_null, 0.0, 0.5, 0.0, rule_r, False, "BUSINESS_RULE_VIOLATION")

    # 7. SCHEMA_DRIFT (DDL değişikliği)
    for _ in range(n_per_class):
        row_r = float(np.clip(rng.normal(1.0, 0.01), 0.97, 1.03))
        add_sample(row_r, base_null, 0.0, 0.5, 0.0, 0.0, True, "SCHEMA_DRIFT")

    return pd.DataFrame(records)


def predict_rule_based_baseline(df: pd.DataFrame) -> list[str]:
    """Klasik sabit eşikli (Rule-Only) kural tabanlı baseline sınıflandırıcı.

    ML (Isolation Forest / Naive Bayes) kullanmaz; yalnızca katı sabit eşiklere bakar.
    """
    preds = []
    for _, r in df.iterrows():
        prof = BASELINE_PROFILES.get((r["layer_name"], r["table_name"]), {"rows": 76731.0, "null": 0.0095, "dup": 0.0})
        row_ratio = r["row_count"] / prof["rows"]
        null_delta = max(0.0, r["null_ratio"] - prof["null"])
        dup_delta = max(0.0, r["duplicate_ratio"] - prof["dup"])

        if r["schema_hash"] != r["expected_hash"]:
            preds.append("SCHEMA_DRIFT")
        elif r["orphan_ratio"] > 0.02:
            preds.append("REFERENTIAL_INTEGRITY_ERROR")
        elif r["rule_violation_ratio"] > 0.02:
            preds.append("BUSINESS_RULE_VIOLATION")
        elif r["freshness_delay_minutes"] > 30.0:
            preds.append("SOURCE_INGESTION_DELAY")
        elif dup_delta > 0.20 or row_ratio > 1.40:
            preds.append("PIPELINE_RETRY_ERROR")
        elif null_delta > 0.05:
            preds.append("UPSTREAM_API_FAILURE")
        elif r["freshness_delay_minutes"] > 8.0:
            # Katı statik gecikme eşiği doğal operasyonel dalgalanmalarda FP üretir
            preds.append("SOURCE_INGESTION_DELAY")
        else:
            preds.append("HEALTHY")
    return preds


def predict_isolation_forest_only(df: pd.DataFrame) -> list[str]:
    """Ablation çalışması: Yalnızca denetimsiz Isolation Forest (kural/hash/Naive Bayes yok).

    30 günlük sağlıklı baseline üzerinde eğitilir ve ikili karar ('ANOMALY' / 'HEALTHY') döndürür.
    """
    models_cache = {}
    preds = []

    for _, r in df.iterrows():
        key = (r["layer_name"], r["table_name"])
        if key not in models_cache:
            prof = BASELINE_PROFILES.get(key, {"rows": 76731.0, "null": 0.0, "dup": 0.0, "fresh": 0.5})
            rng = np.random.default_rng(seed=42)
            base_rows = float(prof["rows"])
            base_null = float(prof["null"])
            base_dup = float(prof["dup"])
            base_fresh = float(prof["fresh"])

            syn = pd.DataFrame({
                "row_count": [
                    max(1.0, round(base_rows + (rng.normal(0, base_rows * 0.005) if base_rows > 100 else 0.0)))
                    for _ in range(30)
                ],
                "null_ratio": [
                    max(0.0, round(base_null + (rng.normal(0, 0.0005) if base_null > 0 else 0.0), 4))
                    for _ in range(30)
                ],
                "duplicate_ratio": [base_dup] * 30,
                "freshness_delay_minutes": [
                    round(float(rng.uniform(0.0, 1.5)), 2) if base_fresh > 0 else 0.0
                    for _ in range(30)
                ],
                "orphan_ratio": [0.0] * 30,
                "rule_violation_ratio": [0.0] * 30,
            })
            model = IsolationForest(n_estimators=100, contamination=0.02, random_state=42)
            model.fit(syn[IF_FEATURES])
            models_cache[key] = model

        row_df = pd.DataFrame([{col: float(r[col]) for col in IF_FEATURES}])
        pred = models_cache[key].predict(row_df[IF_FEATURES])[0]
        preds.append("ANOMALY" if pred == -1 else "HEALTHY")

    return preds


def predict_hybrid_pipeline(df: pd.DataFrame, clf) -> list[str]:
    """Gerçek üretim hattındaki Hibrit (Isolation Forest + Gaussian NB + Deterministik Kural) tahminini yürütür."""
    preds = []
    ts_base = pd.Timestamp("2026-11-26 10:00:00")
    ts_now = pd.Timestamp("2026-11-27 10:00:00")

    for _, r in df.iterrows():
        prof = BASELINE_PROFILES.get(
            (r["layer_name"], r["table_name"]), {"rows": 76731.0, "null": 0.0, "dup": 0.0, "fresh": 0.5}
        )
        eval_metrics = pd.DataFrame([
            {
                "measured_at": ts_base,
                "layer_name": r["layer_name"],
                "table_name": r["table_name"],
                "column_name": r["column_name"],
                "row_count": float(prof["rows"]),
                "null_ratio": float(prof["null"]),
                "duplicate_ratio": float(prof["dup"]),
                "freshness_delay_minutes": float(prof["fresh"]),
                "orphan_ratio": 0.0,
                "rule_violation_ratio": 0.0,
                "schema_hash": r["expected_hash"],
            },
            {
                "measured_at": ts_now,
                "layer_name": r["layer_name"],
                "table_name": r["table_name"],
                "column_name": r["column_name"],
                "row_count": float(r["row_count"]),
                "null_ratio": float(r["null_ratio"]),
                "duplicate_ratio": float(r["duplicate_ratio"]),
                "freshness_delay_minutes": float(r["freshness_delay_minutes"]),
                "orphan_ratio": float(r["orphan_ratio"]),
                "rule_violation_ratio": float(r["rule_violation_ratio"]),
                "schema_hash": r["schema_hash"],
            },
        ])
        anomalies = detect_active_anomalies(eval_metrics)
        if anomalies.empty:
            preds.append("HEALTHY")
            continue

        nb_input = anomalies[NB_FEATURES].copy()
        nb_input["duplicate_ratio"] = anomalies["duplicate_delta"]
        probs = clf.predict_proba(nb_input)
        anomalies["predicted_root_cause"] = clf.classes_[np.argmax(probs, axis=1)]
        anomalies["confidence"] = np.max(probs, axis=1).round(4)
        anomalies = apply_deterministic_rules(anomalies)
        preds.append(str(anomalies["predicted_root_cause"].iloc[0]))
    return preds


def compute_binary_error_rates(y_true: list[str], y_pred: list[str]) -> dict:
    """Anomali tespiti için ikili (HEALTHY vs ANOMALY) doğruluk, F1, FP/FN/FPR/FNR metriklerini hesaplar."""
    true_anom = np.array([y != "HEALTHY" for y in y_true], dtype=int)
    pred_anom = np.array([y != "HEALTHY" for y in y_pred], dtype=int)

    tp = int(np.sum((true_anom == 1) & (pred_anom == 1)))
    tn = int(np.sum((true_anom == 0) & (pred_anom == 0)))
    fp = int(np.sum((true_anom == 0) & (pred_anom == 1)))
    fn = int(np.sum((true_anom == 1) & (pred_anom == 0)))

    fpr = fp / (fp + tn) if (fp + tn) > 0 else 0.0
    fnr = fn / (fn + tp) if (fn + tp) > 0 else 0.0
    return {
        "tp": tp,
        "tn": tn,
        "fp": fp,
        "fn": fn,
        "fpr": round(fpr, 4),
        "fnr": round(fnr, 4),
        "binary_accuracy": round(float(accuracy_score(true_anom, pred_anom)), 4),
        "binary_precision": round(float(precision_score(true_anom, pred_anom, zero_division=0)), 4),
        "binary_recall": round(float(recall_score(true_anom, pred_anom, zero_division=0)), 4),
        "binary_f1": round(float(f1_score(true_anom, pred_anom, zero_division=0)), 4),
    }


def benchmark_latencies(clf) -> dict:
    """ML çıkarım, canlı Gemini API ve 503 fallback geçiş sürelerini milisaniye cinsinden ölçer."""
    ts = pd.Timestamp("2026-11-27 10:00:00")
    sample_metrics = pd.DataFrame([
        {
            "measured_at": ts, "layer_name": "raw", "table_name": "orders", "column_name": "-",
            "row_count": 76731.0, "null_ratio": 0.0902, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.1, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0, "schema_hash": "h1",
        },
        {
            "measured_at": ts, "layer_name": "raw", "table_name": "payments", "column_name": "-",
            "row_count": 141551.0, "null_ratio": 0.0, "duplicate_ratio": 0.4579,
            "freshness_delay_minutes": 0.1, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0, "schema_hash": "h2",
        },
        {
            "measured_at": ts, "layer_name": "dwh", "table_name": "fact_sales", "column_name": "-",
            "row_count": 82731.0, "null_ratio": 0.0093, "duplicate_ratio": 0.0,
            "freshness_delay_minutes": 0.0, "orphan_ratio": 0.0725, "rule_violation_ratio": 0.0, "schema_hash": "h3",
        },
    ])

    ml_times_ms = []
    for _ in range(10):
        t0 = time.perf_counter()
        anoms = detect_active_anomalies(sample_metrics)
        nb_in = anoms[NB_FEATURES].copy()
        nb_in["duplicate_ratio"] = anoms["duplicate_delta"]
        probs = clf.predict_proba(nb_in)
        anoms["predicted_root_cause"] = clf.classes_[np.argmax(probs, axis=1)]
        anoms["confidence"] = np.max(probs, axis=1).round(4)
        apply_deterministic_rules(anoms)
        ml_times_ms.append((time.perf_counter() - t0) * 1000.0)

    # 503 Fallback geçiş süresi (mock 503 hatası)
    dummy_anom = pd.DataFrame([{
        "full_table": "raw.orders", "anomaly_score": -0.22,
        "predicted_root_cause": "UPSTREAM_API_FAILURE", "confidence": 0.99,
        "row_count": 76731, "null_ratio": 0.0902, "duplicate_ratio": 0.0,
        "freshness_delay_minutes": 0.1, "orphan_ratio": 0.0, "rule_violation_ratio": 0.0,
    }])

    fallback_times_ms = []
    mock_client = MagicMock()
    mock_client.models.generate_content.side_effect = RuntimeError("503 UNAVAILABLE")
    old_pytest = os.environ.pop("PYTEST_CURRENT_TEST", None)
    old_key = os.environ.get("GEMINI_API_KEY")
    try:
        os.environ["GEMINI_API_KEY"] = "dummy_key"
        with patch("root_cause_analysis.genai.Client", return_value=mock_client):
            for _ in range(10):
                t0 = time.perf_counter()
                res = attach_gemini_explanations(dummy_anom)
                fallback_times_ms.append((time.perf_counter() - t0) * 1000.0)
        fallback_sample = res.iloc[0]
    finally:
        if old_key is not None:
            os.environ["GEMINI_API_KEY"] = old_key
        else:
            os.environ.pop("GEMINI_API_KEY", None)
        if old_pytest is not None:
            os.environ["PYTEST_CURRENT_TEST"] = old_pytest

    # Canlı Gemini API yanıt süresi (gerçek anahtar varsa ölçülür)
    live_gemini = {"status": "SKIPPED (GEMINI_API_KEY yok)", "latency_ms": None, "sample": ""}
    real_key = os.getenv("GEMINI_API_KEY", "").strip()
    if real_key and real_key != "dummy_key" and "your-gemini" not in real_key:
        old_pt = os.environ.pop("PYTEST_CURRENT_TEST", None)
        try:
            t0 = time.perf_counter()
            live_series = attach_gemini_explanations(dummy_anom)
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            out_text = live_series.iloc[0]
            is_fallback = out_text.startswith("[raw.orders | Güven:")
            live_gemini = {
                "status": "FALLBACK (API erişim/kota hatası)" if is_fallback else "LIVE_SUCCESS",
                "latency_ms": elapsed_ms,
                "sample": out_text,
            }
        finally:
            if old_pt is not None:
                os.environ["PYTEST_CURRENT_TEST"] = old_pt

    return {
        "ml_pipeline_ms": {
            "mean": round(float(np.mean(ml_times_ms)), 2),
            "p95": round(float(np.percentile(ml_times_ms, 95)), 2),
            "min": round(float(np.min(ml_times_ms)), 2),
            "max": round(float(np.max(ml_times_ms)), 2),
            "runs": len(ml_times_ms),
        },
        "fallback_503_ms": {
            "mean": round(float(np.mean(fallback_times_ms)), 3),
            "p95": round(float(np.percentile(fallback_times_ms, 95)), 3),
            "min": round(float(np.min(fallback_times_ms)), 3),
            "max": round(float(np.max(fallback_times_ms)), 3),
            "runs": len(fallback_times_ms),
            "sample": fallback_sample,
        },
        "gemini_live": live_gemini,
    }


def generate_thesis_figures(results: dict) -> list[Path]:
    """Tez ve proje raporu için 300 DPI çözünürlükte yayına hazır PNG grafikleri üretir."""
    if not HAS_MATPLOTLIB:
        return []

    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.edgecolor": "#cbd5e1",
        "axes.linewidth": 0.9,
    })

    fig_dir = PROJECT_ROOT / "reports" / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    generated = []

    # 1. Karışıklık Matrisi (Hibrit Model — Sentetik Benchmark)
    sb_h = results["synthetic_benchmark"]["hybrid"]
    cm = np.array(sb_h["confusion_matrix"])
    labels = [SHORT_CLASS_LABELS[c] for c in results["classes"]]
    n_samples = results["synthetic_benchmark"]["n_samples"]

    fig, ax = plt.subplots(figsize=(8.6, 7.0))
    im = ax.imshow(cm, interpolation="nearest", cmap="Blues")
    cbar = fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)
    cbar.set_label("Örnek Sayısı", fontsize=10, fontweight="bold")

    ax.set_xticks(np.arange(len(labels)))
    ax.set_yticks(np.arange(len(labels)))
    ax.set_xticklabels(labels, rotation=28, ha="right", fontsize=9.5, fontweight="medium")
    ax.set_yticklabels(labels, fontsize=9.5, fontweight="medium")
    ax.set_xlabel("Tahmin Edilen Kök Neden", fontsize=11, fontweight="bold", labelpad=10)
    ax.set_ylabel("Gerçek Kök Neden", fontsize=11, fontweight="bold", labelpad=10)
    ax.set_title(
        f"Hibrit Kök Neden Analizi — Karışıklık Matrisi (n={n_samples})\n"
        f"Doğruluk: %{sb_h['accuracy']*100:.2f}  |  7-Sınıf Macro F1: {sb_h['macro_f1']:.4f}",
        fontsize=11.8,
        fontweight="bold",
        pad=14,
    )

    ax.set_xticks(np.arange(-0.5, len(labels), 1), minor=True)
    ax.set_yticks(np.arange(-0.5, len(labels), 1), minor=True)
    ax.grid(which="minor", color="#e2e8f0", linestyle="-", linewidth=0.8)
    ax.tick_params(which="minor", bottom=False, left=False)

    thresh = cm.max() / 2.0 if cm.max() > 0 else 1.0
    for i in range(cm.shape[0]):
        for j in range(cm.shape[1]):
            val = cm[i, j]
            color = "white" if val > thresh else "#1e293b"
            ax.text(j, i, str(val), ha="center", va="center", color=color, fontsize=10, fontweight="bold")

    plt.tight_layout()
    cm_path = fig_dir / "confusion_matrix.png"
    fig.savefig(cm_path, dpi=300, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    generated.append(cm_path)

    # 2. Baseline & Ablation Kıyaslama Grafiği (Yüzde formatında)
    sb = results["synthetic_benchmark"]
    approaches = [
        ("Rule-Only Baseline", sb["rule_only_baseline"]["binary_errors"], "#64748b"),
        ("Yalnızca Isolation Forest (Ablation)", sb["isolation_forest_only"]["binary_errors"], "#f59e0b"),
        ("Önerilen Hibrit (IF + NB + Kural)", sb["hybrid"]["binary_errors"], "#10b981"),
    ]
    metric_keys = [
        ("binary_accuracy", "İkili Doğruluk (↑)"),
        ("binary_f1", "İkili F1-Score (↑)"),
        ("fpr", "FPR — Yanlış Alarm (↓)"),
        ("fnr", "FNR — Kaçırılan Arıza (↓)"),
    ]

    x = np.arange(len(metric_keys))
    width = 0.25
    fig, ax = plt.subplots(figsize=(10.6, 5.6))
    for idx, (label, err_dict, color) in enumerate(approaches):
        vals = [err_dict[k] * 100.0 for k, _ in metric_keys]
        bars = ax.bar(
            x + (idx - 1) * width,
            vals,
            width,
            label=label,
            color=color,
            edgecolor="white",
            linewidth=0.6,
        )
        for b in bars:
            h = b.get_height()
            ax.text(
                b.get_x() + b.get_width() / 2.0,
                h + 1.6,
                f"%{h:.1f}",
                ha="center",
                va="bottom",
                fontsize=8.8,
                fontweight="bold",
                color="#1e293b",
            )

    ax.set_ylim(0, 114)
    ax.set_xticks(x)
    ax.set_xticklabels([title for _, title in metric_keys], fontsize=10, fontweight="medium")
    ax.set_ylabel("Oran (%)", fontsize=10.5, fontweight="bold")
    ax.set_title(
        f"Ablation & Baseline Karşılaştırması (Sentetik Benchmark, n={n_samples})",
        fontsize=12.5,
        fontweight="bold",
        pad=14,
    )
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.set_axisbelow(True)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=3, frameon=False, fontsize=9.5)
    plt.tight_layout()
    comp_path = fig_dir / "baseline_vs_hybrid.png"
    fig.savefig(comp_path, dpi=300, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    generated.append(comp_path)

    # 3. Gecikme ve Dayanıklılık Grafiği
    lat = results["latencies"]
    lat_labels = [
        "Gemini 503 → Fallback\n(Otomatik Yedek Geçişi)",
        "ML Hattı (3 Tablo)\n(Isolation Forest + Naive Bayes)",
    ]
    lat_means = [lat["fallback_503_ms"]["mean"], lat["ml_pipeline_ms"]["mean"]]
    lat_p95s = [lat["fallback_503_ms"]["p95"], lat["ml_pipeline_ms"]["p95"]]
    lat_colors = ["#10b981", "#2563eb"]

    if lat["gemini_live"]["latency_ms"] is not None:
        status_str = str(lat["gemini_live"]["status"])
        if "LIVE_SUCCESS" in status_str:
            gemini_lbl = "Canlı Gemini API\n(Başarılı Yanıt)"
            gemini_col = "#7c3aed"
        else:
            gemini_lbl = "Canlı Gemini API\n(Zaman Aşımı → Fallback)"
            gemini_col = "#8b5cf6"
        lat_labels.append(gemini_lbl)
        lat_means.append(float(lat["gemini_live"]["latency_ms"]))
        lat_p95s.append(float(lat["gemini_live"]["latency_ms"]))
        lat_colors.append(gemini_col)

    fig, ax = plt.subplots(figsize=(10.5, 4.8))
    y = np.arange(len(lat_labels))
    use_log = max(lat_means) / max(min(lat_means), 0.01) > 25
    bars = ax.barh(y, lat_means, color=lat_colors, alpha=0.90, height=0.50, edgecolor="white", linewidth=0.6)

    if use_log:
        ax.set_xscale("log")
        x_min = max(min(lat_means) * 0.35, 0.05)
        x_max = max(lat_p95s) * 90.0
        ax.set_xlim(x_min, x_max)
        x_label = "Ortalama Süre — Logaritmik Ölçek (ms)"
    else:
        ax.set_xlim(0, max(lat_p95s) * 1.45)
        x_label = "Ortalama Süre (ms)"

    for bar, mean_v, p95_v in zip(bars, lat_means, lat_p95s):
        x_pos = mean_v * (1.28 if use_log else 1.03)
        text_lbl = f"{mean_v:.2f} ms (P95: {p95_v:.2f} ms)" if mean_v != p95_v else f"{mean_v:,.2f} ms"
        ax.text(
            x_pos,
            bar.get_y() + bar.get_height() / 2.0,
            text_lbl,
            va="center",
            ha="left",
            fontsize=9.3,
            fontweight="bold",
            color="#1e293b",
        )

    ax.set_yticks(y)
    ax.set_yticklabels(lat_labels, fontsize=9.8, fontweight="medium")
    ax.invert_yaxis()
    ax.set_xlabel(x_label, fontsize=10.5, fontweight="bold")
    ax.set_title("Çıkarım Süresi ve 503 Fallback Dayanıklılık Ölçümleri", fontsize=12.2, fontweight="bold", pad=12)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(axis="x", linestyle="--", alpha=0.35)
    ax.set_axisbelow(True)
    plt.tight_layout()
    lat_path = fig_dir / "latency_benchmark.png"
    fig.savefig(lat_path, dpi=300, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    generated.append(lat_path)

    return generated


def evaluate_all() -> dict:
    """Tüm değerlendirme deneylerini çalıştırır, rapor, grafik ve JSON çıktılarını üretir."""
    clf = train_root_cause_classifier()

    chaos_df = build_chaos_scenario_cases()
    synth_df = build_synthetic_benchmark_dataset(n_per_class=80, seed=2026)

    chaos_true = chaos_df["true_label"].tolist()
    chaos_pred_hybrid = predict_hybrid_pipeline(chaos_df, clf)
    chaos_pred_rule = predict_rule_based_baseline(chaos_df)
    chaos_pred_if_only = predict_isolation_forest_only(chaos_df)

    synth_true = synth_df["true_label"].tolist()
    synth_pred_hybrid = predict_hybrid_pipeline(synth_df, clf)
    synth_pred_rule = predict_rule_based_baseline(synth_df)
    synth_pred_if_only = predict_isolation_forest_only(synth_df)

    def summarize(y_true, y_pred):
        report_dict = classification_report(
            y_true, y_pred, labels=CLASSES, output_dict=True, zero_division=0
        )
        cm = confusion_matrix(y_true, y_pred, labels=CLASSES)
        err = compute_binary_error_rates(y_true, y_pred)
        return {
            "accuracy": round(float(accuracy_score(y_true, y_pred)), 4),
            "macro_precision": round(float(precision_score(y_true, y_pred, average="macro", zero_division=0)), 4),
            "macro_recall": round(float(recall_score(y_true, y_pred, average="macro", zero_division=0)), 4),
            "macro_f1": round(float(f1_score(y_true, y_pred, average="macro", zero_division=0)), 4),
            "weighted_f1": round(float(f1_score(y_true, y_pred, average="weighted", zero_division=0)), 4),
            "binary_errors": err,
            "per_class": {
                cls: {
                    "precision": round(float(report_dict[cls]["precision"]), 4),
                    "recall": round(float(report_dict[cls]["recall"]), 4),
                    "f1": round(float(report_dict[cls]["f1-score"]), 4),
                    "support": int(report_dict[cls]["support"]),
                }
                for cls in CLASSES
            },
            "confusion_matrix": cm.tolist(),
        }

    def summarize_binary_only(y_true, y_pred):
        err = compute_binary_error_rates(y_true, y_pred)
        per_class_detection = {}
        for cls in CLASSES:
            idxs = [i for i, yt in enumerate(y_true) if yt == cls]
            if not idxs:
                continue
            detected = sum(1 for i in idxs if y_pred[i] != "HEALTHY")
            per_class_detection[cls] = {
                "detected_as_anomaly": detected,
                "total": len(idxs),
                "rate": round(detected / len(idxs), 4),
            }
        return {
            "accuracy": None,
            "macro_f1": None,
            "binary_errors": err,
            "per_class_anomaly_rate": per_class_detection,
        }

    results = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "classes": CLASSES,
        "chaos_scenarios": {
            "n_samples": len(chaos_df),
            "hybrid": summarize(chaos_true, chaos_pred_hybrid),
            "rule_only_baseline": summarize(chaos_true, chaos_pred_rule),
            "isolation_forest_only": summarize_binary_only(chaos_true, chaos_pred_if_only),
            "details": [
                {
                    "case_id": row["case_id"],
                    "true": yt,
                    "hybrid_pred": yh,
                    "rule_pred": yr,
                    "if_only_pred": yif,
                }
                for (_, row), yt, yh, yr, yif in zip(
                    chaos_df.iterrows(), chaos_true, chaos_pred_hybrid, chaos_pred_rule, chaos_pred_if_only
                )
            ],
        },
        "synthetic_benchmark": {
            "n_samples": len(synth_df),
            "hybrid": summarize(synth_true, synth_pred_hybrid),
            "rule_only_baseline": summarize(synth_true, synth_pred_rule),
            "isolation_forest_only": summarize_binary_only(synth_true, synth_pred_if_only),
        },
        "latencies": benchmark_latencies(clf),
    }

    figure_paths = generate_thesis_figures(results)
    results["figures"] = [str(p.relative_to(PROJECT_ROOT)) for p in figure_paths]

    write_markdown_report(results)
    reports_dir = PROJECT_ROOT / "reports"
    reports_dir.mkdir(exist_ok=True)
    (reports_dir / "model_evaluation_results.json").write_text(
        json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return results


def _format_confusion_matrix_md(cm: list[list[int]], labels: list[str]) -> str:
    cols = [SHORT_CLASS_LABELS[c] for c in labels]
    df_cm = pd.DataFrame(cm, index=[f"Gerçek: {SHORT_CLASS_LABELS[c]}" for c in labels], columns=cols)
    return df_cm.to_markdown()


def write_markdown_report(results: dict) -> Path:
    """Değerlendirme sonuçlarını reports/model_evaluation_report.md olarak yazar."""
    sb_h = results["synthetic_benchmark"]["hybrid"]
    sb_r = results["synthetic_benchmark"]["rule_only_baseline"]
    sb_if = results["synthetic_benchmark"]["isolation_forest_only"]
    ch_h = results["chaos_scenarios"]["hybrid"]
    ch_r = results["chaos_scenarios"]["rule_only_baseline"]
    ch_if = results["chaos_scenarios"]["isolation_forest_only"]
    lat = results["latencies"]

    per_class_rows = []
    for cls in results["classes"]:
        m = sb_h["per_class"][cls]
        if_det = sb_if["per_class_anomaly_rate"].get(cls, {})
        per_class_rows.append({
            "Kök Neden Sınıfı": cls,
            "Hibrit Precision": f"{m['precision']:.4f}",
            "Hibrit Recall": f"{m['recall']:.4f}",
            "Hibrit F1": f"{m['f1']:.4f}",
            "IF-Only Yakalama": f"{if_det.get('detected_as_anomaly', 0)}/{if_det.get('total', 0)}",
            "Örnek Sayısı": m["support"],
        })
    per_class_df = pd.DataFrame(per_class_rows)

    def _row(dataset_label: str, approach: str, res_obj: dict) -> dict:
        be = res_obj["binary_errors"]
        return {
            "Veri Kümesi": dataset_label,
            "Yaklaşım": approach,
            "İkili Doğruluk": f"{be['binary_accuracy']:.4f}",
            "İkili F1": f"{be['binary_f1']:.4f}",
            "7-Sınıf Macro F1": f"{res_obj['macro_f1']:.4f}" if res_obj["macro_f1"] is not None else "N/A (Denetimsiz)",
            "FP": be["fp"],
            "FN": be["fn"],
            "FPR": f"{be['fpr']*100:.2f}%",
            "FNR": f"{be['fnr']*100:.2f}%",
        }

    ch_lbl = f"8 Kaos Senaryosu (n={results['chaos_scenarios']['n_samples']})"
    sb_lbl = f"Sentetik Benchmark (n={results['synthetic_benchmark']['n_samples']})"
    compare_df = pd.DataFrame([
        _row(ch_lbl, "Kural Tabanlı Baseline (Rule-Only)", ch_r),
        _row(ch_lbl, "Yalnızca Isolation Forest (Ablation)", ch_if),
        _row(ch_lbl, "Hibrit (IF + Naive Bayes + Kural)", ch_h),
        _row(sb_lbl, "Kural Tabanlı Baseline (Rule-Only)", sb_r),
        _row(sb_lbl, "Yalnızca Isolation Forest (Ablation)", sb_if),
        _row(sb_lbl, "Hibrit (IF + Naive Bayes + Kural)", sb_h),
    ])

    gemini_lat = f"{lat['gemini_live']['latency_ms']} ms" if lat["gemini_live"]["latency_ms"] is not None else "N/A"
    latency_df = pd.DataFrame([
        {
            "Bileşen": "Isolation Forest + Gaussian Naive Bayes (3 tablo)",
            "Durum": "SUCCESS",
            "Ortalama (ms)": lat["ml_pipeline_ms"]["mean"],
            "P95 (ms)": lat["ml_pipeline_ms"]["p95"],
            "Min / Max (ms)": f"{lat['ml_pipeline_ms']['min']} / {lat['ml_pipeline_ms']['max']}",
        },
        {
            "Bileşen": "Gemini API Canlı Açıklama Üretimi",
            "Durum": lat["gemini_live"]["status"],
            "Ortalama (ms)": gemini_lat,
            "P95 (ms)": gemini_lat,
            "Min / Max (ms)": gemini_lat,
        },
        {
            "Bileşen": "Gemini 503 → Kural Tabanlı Fallback Geçişi",
            "Durum": "FALLBACK_OK",
            "Ortalama (ms)": lat["fallback_503_ms"]["mean"],
            "P95 (ms)": lat["fallback_503_ms"]["p95"],
            "Min / Max (ms)": f"{lat['fallback_503_ms']['min']} / {lat['fallback_503_ms']['max']}",
        },
    ])

    lines = [
        "# Model Değerlendirme, Ablation ve Performans Kıyaslama Raporu",
        f"**Oluşturma Tarihi:** {results['generated_at']}",
        "**Değerlendirilen Mimari:** Isolation Forest + Gaussian Naive Bayes + Deterministik Kurallar + Gemini RCA",
        "",
        "## 1. Baseline & Ablation Kıyaslaması (FP / FN Analizi)",
        compare_df.to_markdown(index=False),
        "",
    ]
    if HAS_MATPLOTLIB:
        lines.extend(["![Baseline ve Ablation Kıyaslaması](figures/baseline_vs_hybrid.png)", ""])

    lines.extend([
        f"## 2. Sınıf Bazlı Sınıflandırma Metrikleri (Sentetik Benchmark, n={results['synthetic_benchmark']['n_samples']})",
        per_class_df.to_markdown(index=False),
        "",
        f"- **Hibrit 7-Sınıf Doğruluk (Accuracy):** `{sb_h['accuracy']:.4f}`",
        f"- **Hibrit Macro Precision / Recall / F1:** `{sb_h['macro_precision']:.4f}` / `{sb_h['macro_recall']:.4f}` / `{sb_h['macro_f1']:.4f}`",
        "",
        "## 3. Karmaşıklık Matrisi (Confusion Matrix — Hibrit Model, Sentetik Benchmark)",
        _format_confusion_matrix_md(sb_h["confusion_matrix"], results["classes"]),
        "",
    ])
    if HAS_MATPLOTLIB:
        lines.extend(["![Karışıklık Matrisi](figures/confusion_matrix.png)", ""])

    lines.extend([
        "## 4. Gecikme (Latency) ve Dayanıklılık Ölçümleri",
        latency_df.to_markdown(index=False),
        "",
    ])
    if HAS_MATPLOTLIB:
        lines.extend(["![Gecikme ve Fallback Ölçümleri](figures/latency_benchmark.png)", ""])

    if lat["gemini_live"]["sample"]:
        lines.extend([
            "### Canlı Gemini Yanıt Örneği",
            f"> {lat['gemini_live']['sample']}",
            "",
        ])

    reports_dir = PROJECT_ROOT / "reports"
    reports_dir.mkdir(exist_ok=True)
    out_path = reports_dir / "model_evaluation_report.md"
    out_path.write_text("\n".join(lines), encoding="utf-8")
    return out_path


if __name__ == "__main__":
    res = evaluate_all()
    sb = res["synthetic_benchmark"]
    print("=== MODEL DEĞERLENDİRME & ABLATION TAMAMLANDI ===")
    print(f"8 Kaos Senaryosu (Hibrit) Accuracy: {res['chaos_scenarios']['hybrid']['accuracy']:.4f}")
    print(
        f"Sentetik Benchmark (n={sb['n_samples']}):\n"
        f"  - Rule-Only Baseline : İkili F1={sb['rule_only_baseline']['binary_errors']['binary_f1']:.4f} | "
        f"7-Sınıf Macro F1={sb['rule_only_baseline']['macro_f1']:.4f} | "
        f"FPR={sb['rule_only_baseline']['binary_errors']['fpr']*100:.2f}%, "
        f"FNR={sb['rule_only_baseline']['binary_errors']['fnr']*100:.2f}%\n"
        f"  - Yalnızca IF (Abl.) : İkili F1={sb['isolation_forest_only']['binary_errors']['binary_f1']:.4f} | "
        f"7-Sınıf Macro F1=N/A | "
        f"FPR={sb['isolation_forest_only']['binary_errors']['fpr']*100:.2f}%, "
        f"FNR={sb['isolation_forest_only']['binary_errors']['fnr']*100:.2f}%\n"
        f"  - Hibrit Mimari      : İkili F1={sb['hybrid']['binary_errors']['binary_f1']:.4f} | "
        f"7-Sınıf Macro F1={sb['hybrid']['macro_f1']:.4f} | "
        f"FPR={sb['hybrid']['binary_errors']['fpr']*100:.2f}%, "
        f"FNR={sb['hybrid']['binary_errors']['fnr']*100:.2f}%"
    )
    print(
        f"Gecikme -> ML: {res['latencies']['ml_pipeline_ms']['mean']} ms | "
        f"Gemini Live: {res['latencies']['gemini_live']['latency_ms']} ms ({res['latencies']['gemini_live']['status']}) | "
        f"503 Fallback: {res['latencies']['fallback_503_ms']['mean']} ms"
    )
    print("Rapor kaydedildi: reports/model_evaluation_report.md")
    if res["figures"]:
        print("Grafikler (300 DPI):", ", ".join(res["figures"]))
    else:
        print("Uyarı: matplotlib yüklü olmadığı için PNG grafikleri atlandı (`pip install matplotlib`).")