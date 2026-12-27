import os

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from google import genai
from sklearn.ensemble import IsolationForest
from sklearn.naive_bayes import GaussianNB
from sqlalchemy import create_engine, text

load_dotenv(override=True)

DEFAULT_DB_URI = "postgresql+psycopg2://datauser:datapass@localhost:5433/enterprise_dwh"
IF_FEATURES = [
    "row_count",
    "null_ratio",
    "duplicate_ratio",
    "freshness_delay_minutes",
    "orphan_ratio",
    "rule_violation_ratio",
]
NB_FEATURES = [
    "row_count_ratio",
    "null_ratio",
    "duplicate_ratio",
    "freshness_delay_minutes",
    "orphan_ratio",
    "rule_violation_ratio",
]

BASELINE_PROFILES = {
    ("raw", "orders"): {"rows": 76731.0, "null": 0.0095, "dup": 0.0, "fresh": 0.5},
    ("raw", "payments"): {"rows": 76731.0, "null": 0.0, "dup": 0.0, "fresh": 0.5},
    ("ods", "customers"): {"rows": 1000.0, "null": 0.0, "dup": 0.0, "fresh": 0.0},
    ("ods", "orders"): {"rows": 76731.0, "null": 0.0095, "dup": 0.0, "fresh": 0.5},
    ("ods", "payments"): {"rows": 76731.0, "null": 0.0, "dup": 0.0, "fresh": 0.5},
    ("dwh", "fact_sales"): {"rows": 76731.0, "null": 0.0095, "dup": 0.0, "fresh": 0.0},
    ("dwh", "sales_daily"): {"rows": 90.0, "null": 0.0, "dup": 0.0, "fresh": 0.0},
    ("dm", "customer_kpi_mart"): {"rows": 1000.0, "null": 0.0, "dup": 0.0, "fresh": 0.0},
    ("dm", "layer_reconciliation_mart"): {"rows": 1.0, "null": 0.0, "dup": 0.0, "fresh": 0.0},
}

FALLBACK_TEMPLATES = {
    "UPSTREAM_API_FAILURE": (
        "Kaynak API veya üst katman veri aktarımında eksik alan (NULL) artışı tespit edildi; "
        "ilgili ETL görevindeki kaynak şema doğrulaması ve API yanıt kontrolleri gözden geçirilmelidir."
    ),
    "PIPELINE_RETRY_ERROR": (
        "Ham veri (raw) yükleme adımının mükerrer çalışması nedeniyle satır sayısı ve tekrar oranı yükseldi; "
        "yükleme görevine idempotency (TRUNCATE veya MERGE) kontrolü eklenmelidir."
    ),
    "SOURCE_INGESTION_DELAY": (
        "Kaynak sistemden veri gelişinde gecikme ve satır hacmi düşüşü saptandı; "
        "Airflow upstream sensörleri ve kaynak veritabanı bağlantı zaman aşımları kontrol edilmelidir."
    ),
    "REFERENTIAL_INTEGRITY_ERROR": (
        "Olgu (fact) tablosunda boyut (dim_customers) karşılığı bulunmayan yetim kayıtlar (orphan records) tespit edildi; "
        "master veri (CRM) senkronizasyon sırası ve foreign key kontrolleri incelenmelidir."
    ),
    "BUSINESS_RULE_VIOLATION": (
        "Negatif tutar veya boş birincil anahtar içeren kayıtlar tespit edilerek staging aşamasında karantinaya alındı; "
        "kaynak POS/ödeme geçidi validasyon kuralları kontrol edilmelidir."
    ),
    "SCHEMA_DRIFT": (
        "Hedef tablonun sütun yapısı veya veri tiplerinde (schema_hash) beklenmeyen DDL değişikliği tespit edildi; "
        "kaynak veritabanı değişiklik günlükleri ve ETL şema eşlemeleri güncellenmelidir."
    ),
    "RECONCILIATION_MISMATCH": (
        "ETL katmanları (ODS ve DWH) arasında satır sayısı veya finansal tutar mutabakat farkı oluştu; "
        "dönüşüm filtreleri ve karantina kayıtları denetlenmelidir."
    ),
}


def load_metrics(engine) -> pd.DataFrame:
    """Veritabanından toplanan kalite metriklerini yükler."""
    query = text("""
        SELECT measured_at,
               layer_name,
               table_name,
               COALESCE(column_name, '-') AS column_name,
               row_count,
               null_ratio,
               duplicate_ratio,
               freshness_delay_minutes,
               COALESCE(orphan_ratio, 0) AS orphan_ratio,
               COALESCE(rule_violation_ratio, 0) AS rule_violation_ratio,
               schema_hash
        FROM quality.data_quality_metrics
        ORDER BY measured_at ASC
    """)
    df = pd.read_sql(query, engine)
    for col in IF_FEATURES:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0).astype(float)
    return df


def load_ground_truth(engine) -> pd.DataFrame:
    """Referans anomali kayıtlarını (Ground Truth) yükler."""
    query = text("""
        SELECT incident_id, incident_type, injected_at, affected_table, expected_root_cause
        FROM quality.injected_incidents
        ORDER BY injected_at DESC
    """)
    return pd.read_sql(query, engine)


def detect_active_anomalies(metrics_df: pd.DataFrame) -> pd.DataFrame:
    """
    30 günlük sentetik baseline + tarihsel metrikler üzerinde Isolation Forest eğitir
    ve en son ölçüm periyodundaki aktif anomalileri, kural ihlallerini ve şema kaymalarını döndürür.
    """
    if metrics_df.empty:
        return pd.DataFrame()

    latest_ts = metrics_df["measured_at"].max()
    group_cols = ["layer_name", "table_name", "column_name"]
    rng = np.random.default_rng(seed=42)
    synthetic_rows = []

    baseline_hashes = (
        metrics_df.sort_values("measured_at")
        .groupby(["layer_name", "table_name"])["schema_hash"]
        .first()
        .to_dict()
    )

    for (layer_name, table_name, column_name), group in metrics_df.groupby(group_cols):
        first_ts = pd.Timestamp(group["measured_at"].min())
        prof = BASELINE_PROFILES.get((layer_name, table_name), {"rows": 1000.0, "null": 0.0, "dup": 0.0, "fresh": 0.0})
        base_rows = prof["rows"]
        base_null = prof["null"]
        base_dup = prof["dup"]
        base_fresh = prof["fresh"]
        base_hash = baseline_hashes.get((layer_name, table_name), "")

        for day_offset in range(30, 0, -1):
            row_noise = rng.normal(0, base_rows * 0.005) if base_rows > 100 else 0.0
            null_noise = rng.normal(0, 0.0005) if base_null > 0 else 0.0
            fresh_noise = rng.uniform(0.0, 1.5) if base_fresh > 0 else 0.0

            synthetic_rows.append({
                "measured_at": first_ts - pd.Timedelta(days=day_offset),
                "layer_name": layer_name,
                "table_name": table_name,
                "column_name": column_name,
                "row_count": max(1, round(base_rows + row_noise)),
                "null_ratio": max(0.0, round(base_null + null_noise, 4)),
                "duplicate_ratio": base_dup,
                "freshness_delay_minutes": round(fresh_noise, 2),
                "orphan_ratio": 0.0,
                "rule_violation_ratio": 0.0,
                "schema_hash": base_hash,
                "baseline_rows": float(base_rows),
                "baseline_dup": float(base_dup),
                "baseline_null": float(base_null),
            })

    metrics_df = metrics_df.copy()
    metrics_df["baseline_rows"] = [
        BASELINE_PROFILES.get((r["layer_name"], r["table_name"]), {"rows": 1000.0})["rows"]
        for _, r in metrics_df.iterrows()
    ]
    metrics_df["baseline_dup"] = [
        BASELINE_PROFILES.get((r["layer_name"], r["table_name"]), {"dup": 0.0})["dup"]
        for _, r in metrics_df.iterrows()
    ]
    metrics_df["baseline_null"] = [
        BASELINE_PROFILES.get((r["layer_name"], r["table_name"]), {"null": 0.0})["null"]
        for _, r in metrics_df.iterrows()
    ]
    dataset = pd.concat([pd.DataFrame(synthetic_rows), metrics_df], ignore_index=True)

    results = []
    for (layer_name, table_name, _), group in dataset.groupby(group_cols):
        group = group.copy()
        model = IsolationForest(n_estimators=100, contamination=0.02, random_state=42)
        model.fit(group[IF_FEATURES])
        group["anomaly_score"] = model.decision_function(group[IF_FEATURES]).round(4)
        group["row_count_ratio"] = (group["row_count"] / group["baseline_rows"]).round(4)
        group["duplicate_delta"] = np.maximum(0.0, group["duplicate_ratio"] - group["baseline_dup"]).round(4)
        group["null_delta"] = np.maximum(0.0, group["null_ratio"] - group["baseline_null"]).round(4)

        expected_hash = baseline_hashes.get((layer_name, table_name), "")
        group["has_schema_drift"] = (group["schema_hash"].notna()) & (group["schema_hash"] != expected_hash)
        group["has_domain_violation"] = (group["orphan_ratio"] > 0.01) | (group["rule_violation_ratio"] > 0.01)
        group["has_metric_spike"] = (
                (group["null_delta"] > 0.03)
                | (group["duplicate_delta"] > 0.15)
                | (group["freshness_delay_minutes"] > 30.0)
                | ((group["freshness_delay_minutes"] > 15.0) & (group["row_count_ratio"] < 0.85))
                | (group["row_count_ratio"] > 1.35)
        )

        group["prediction"] = np.where(
            (group["anomaly_score"] < -0.15)
            | (group["has_schema_drift"])
            | (group["has_domain_violation"])
            | (group["has_metric_spike"]),
            -1,
            1,
        )
        results.append(group)

    result_df = pd.concat(results, ignore_index=True)
    return result_df[
        (result_df["measured_at"] == latest_ts) & (result_df["prediction"] == -1)
    ].reset_index(drop=True)


def train_root_cause_classifier() -> GaussianNB:
    """6 boyutlu arıza imzaları üzerinde Gaussian Naive Bayes sınıflandırıcısını eğitir."""
    rng = np.random.default_rng(seed=42)
    n_samples = 80

    healthy = pd.DataFrame({
        "row_count_ratio": rng.normal(1.0, 0.02, n_samples),
        "null_ratio": np.clip(rng.normal(0.005, 0.004, n_samples), 0, 0.02),
        "duplicate_ratio": np.clip(rng.normal(0.0, 0.001, n_samples), 0, 0.01),
        "freshness_delay_minutes": np.clip(rng.normal(1.0, 0.5, n_samples), 0, 5),
        "orphan_ratio": np.clip(rng.normal(0.0, 0.001, n_samples), 0, 0.005),
        "rule_violation_ratio": np.clip(rng.normal(0.0, 0.001, n_samples), 0, 0.005),
        "root_cause": "HEALTHY",
    })

    upstream_api = pd.DataFrame({
        "row_count_ratio": np.clip(rng.normal(1.0, 0.12, n_samples), 0.45, 1.30),
        "null_ratio": np.clip(rng.normal(0.08, 0.025, n_samples), 0.035, 0.30),
        "duplicate_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.01),
        "freshness_delay_minutes": np.clip(rng.normal(2.0, 2.0, n_samples), 0, 15),
        "orphan_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "rule_violation_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "root_cause": "UPSTREAM_API_FAILURE",
    })

    pipeline_retry = pd.DataFrame({
        "row_count_ratio": np.clip(rng.normal(1.80, 0.25, n_samples), 1.30, 2.50),
        "null_ratio": np.clip(rng.normal(0.01, 0.01, n_samples), 0, 0.05),
        "duplicate_ratio": np.clip(rng.normal(0.35, 0.12, n_samples), 0.15, 0.70),
        "freshness_delay_minutes": np.clip(rng.normal(2.0, 2.0, n_samples), 0, 15),
        "orphan_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "rule_violation_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "root_cause": "PIPELINE_RETRY_ERROR",
    })

    source_delay = pd.DataFrame({
        "row_count_ratio": np.clip(rng.normal(0.65, 0.12, n_samples), 0.30, 0.85),
        "null_ratio": np.clip(rng.normal(0.009, 0.004, n_samples), 0, 0.03),
        "duplicate_ratio": np.clip(rng.normal(0.0, 0.001, n_samples), 0, 0.01),
        "freshness_delay_minutes": np.clip(rng.normal(75.0, 15.0, n_samples), 40.0, 150.0),
        "orphan_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "rule_violation_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "root_cause": "SOURCE_INGESTION_DELAY",
    })

    ref_integrity = pd.DataFrame({
        "row_count_ratio": rng.normal(1.05, 0.05, n_samples),
        "null_ratio": np.clip(rng.normal(0.009, 0.004, n_samples), 0, 0.03),
        "duplicate_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.01),
        "freshness_delay_minutes": np.clip(rng.normal(2.0, 2.0, n_samples), 0, 15),
        "orphan_ratio": np.clip(rng.normal(0.08, 0.03, n_samples), 0.02, 0.30),
        "rule_violation_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "root_cause": "REFERENTIAL_INTEGRITY_ERROR",
    })

    business_rule = pd.DataFrame({
        "row_count_ratio": rng.normal(1.05, 0.05, n_samples),
        "null_ratio": np.clip(rng.normal(0.015, 0.01, n_samples), 0, 0.04),
        "duplicate_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.01),
        "freshness_delay_minutes": np.clip(rng.normal(2.0, 2.0, n_samples), 0, 15),
        "orphan_ratio": np.clip(rng.normal(0.0, 0.002, n_samples), 0, 0.005),
        "rule_violation_ratio": np.clip(rng.normal(0.06, 0.025, n_samples), 0.015, 0.25),
        "root_cause": "BUSINESS_RULE_VIOLATION",
    })

    train_df = pd.concat(
        [healthy, upstream_api, pipeline_retry, source_delay, ref_integrity, business_rule],
        ignore_index=True,
    )
    clf = GaussianNB()
    clf.fit(train_df[NB_FEATURES], train_df["root_cause"])
    return clf


def attach_gemini_explanations(anomalies: pd.DataFrame) -> pd.Series:
    """Gemini API ile kök neden açıklaması üretir; model adını .env (GEMINI_MODEL) üzerinden okur."""
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    primary_model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()
    candidate_models = list(
        dict.fromkeys([primary_model, "gemini-3.5-flash-lite", "gemini-3.1-flash-lite"])
    )
    is_pytest = bool(os.getenv("PYTEST_CURRENT_TEST"))
    use_live_api = bool(api_key) and (not is_pytest or api_key == "dummy_key")
    client = genai.Client(api_key=api_key, http_options={"timeout": 10000}) if use_live_api else None

    cache = {}
    explanations = []

    for _, row in anomalies.iterrows():
        cause = row["predicted_root_cause"]
        cache_key = (row["full_table"], cause)
        if cache_key in cache:
            explanations.append(cache[cache_key])
            continue

        fallback_text = (
            f"[{row['full_table']} | Güven: %{row['confidence']*100:.1f}] "
            f"{FALLBACK_TEMPLATES.get(cause, 'Anomali metrikleri ve ETL logları incelenmelidir.')}"
        )

        if not client:
            cache[cache_key] = fallback_text
            explanations.append(fallback_text)
            continue

        prompt = (
            "Sen kıdemli bir Veri Mühendisisin. PostgreSQL (raw -> staging -> ods -> dwh -> dm) ve Apache Airflow "
            "tabanlı bir veri ambarında tespit edilen şu veri kalitesi anomalisi için 2 cümlelik "
            "kısa, teknik bir kök neden açıklaması ve somut çözüm aksiyonu yaz (Türkçe):\n"
            f"- Etkilenen Tablo: {row['full_table']}\n"
            f"- Isolation Forest Skoru: {row['anomaly_score']}\n"
            f"- Kök Neden Sınıfı: {cause} (Olasılık: %{row['confidence']*100:.1f})\n"
            f"- Metrikler -> Satır: {int(row['row_count'])}, NULL: {row['null_ratio']}, "
            f"Duplicate: {row['duplicate_ratio']}, Gecikme(dk): {row['freshness_delay_minutes']}, "
            f"Orphan: {row['orphan_ratio']}, Kural İhlali: {row['rule_violation_ratio']}"
        )

        text_out = None
        for model_name in candidate_models:
            try:
                response = client.models.generate_content(model=model_name, contents=prompt)
                if response.text and response.text.strip():
                    text_out = response.text.strip().replace("\n", " ")
                    break
            except Exception:
                text_out = None

        final_text = text_out if text_out else fallback_text
        cache[cache_key] = final_text
        explanations.append(final_text)

    return pd.Series(explanations, index=anomalies.index)


def save_rca_reports(engine, rca_df: pd.DataFrame, measured_at=None):
    """Kök neden analiz sonuçlarını PostgreSQL quality.rca_reports tablosuna kaydeder.

    Geçmiş koşuların izlenebilmesi için tablo tümüyle TRUNCATE edilmez; yalnızca
    aynı measured_at zaman damgasına ait önceki satırlar temizlenip güncel sonuç eklenir.
    """
    create_sql = """
    CREATE TABLE IF NOT EXISTS quality.rca_reports (
        id SERIAL PRIMARY KEY,
        analyzed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        measured_at TIMESTAMP,
        full_table TEXT,
        column_name TEXT,
        anomaly_score NUMERIC,
        predicted_root_cause TEXT,
        confidence NUMERIC,
        expected_root_cause TEXT,
        is_match BOOLEAN,
        ai_explanation TEXT
    );
    """
    with engine.begin() as conn:
        conn.execute(text(create_sql))
        target_measured_at = measured_at
        if target_measured_at is None and not rca_df.empty:
            target_measured_at = rca_df["measured_at"].iloc[0]
        if target_measured_at is not None:
            conn.execute(
                text("DELETE FROM quality.rca_reports WHERE measured_at = :measured_at;"),
                {"measured_at": target_measured_at},
            )
        if rca_df.empty:
            return
        for _, r in rca_df.iterrows():
            conn.execute(
                text("""
                    INSERT INTO quality.rca_reports (
                        measured_at, full_table, column_name, anomaly_score,
                        predicted_root_cause, confidence, expected_root_cause,
                        is_match, ai_explanation
                    )
                    VALUES (
                        :measured_at, :full_table, :column_name, :anomaly_score,
                        :predicted_root_cause, :confidence, :expected_root_cause,
                        :is_match, :ai_explanation
                    )
                """),
                {
                    "measured_at": r["measured_at"],
                    "full_table": r["full_table"],
                    "column_name": r["column_name"],
                    "anomaly_score": float(r["anomaly_score"]),
                    "predicted_root_cause": r["predicted_root_cause"],
                    "confidence": float(r["confidence"]),
                    "expected_root_cause": r["expected_root_cause"],
                    "is_match": bool(r["is_match"]),
                    "ai_explanation": r["ai_explanation"],
                },
            )


def apply_deterministic_rules(anomalies: pd.DataFrame) -> pd.DataFrame:
    """Deterministik öncelik ve yapısal/kural kontrollerini uygular."""
    anomalies = anomalies.copy()

    # NULL sıçraması varken duplicate artışı ve ciddi gecikme yoksa UPSTREAM_API_FAILURE önceliği
    null_spike_mask = (
        (anomalies["null_delta"] > 0.03)
        & (anomalies["duplicate_delta"] < 0.05)
        & (anomalies["freshness_delay_minutes"] <= 30.0)
    )
    anomalies.loc[null_spike_mask, "predicted_root_cause"] = "UPSTREAM_API_FAILURE"
    anomalies.loc[null_spike_mask, "confidence"] = np.maximum(
        anomalies.loc[null_spike_mask, "confidence"], 0.9900
    )

    # Deterministik yapısal/kural kontrolleri
    rule_mask = anomalies["rule_violation_ratio"] > 0.01
    anomalies.loc[rule_mask, "predicted_root_cause"] = "BUSINESS_RULE_VIOLATION"
    anomalies.loc[rule_mask, "confidence"] = 1.0000
    anomalies.loc[rule_mask, "anomaly_score"] = np.minimum(anomalies.loc[rule_mask, "anomaly_score"], -0.2200)

    orphan_mask = anomalies["orphan_ratio"] > 0.01
    anomalies.loc[orphan_mask, "predicted_root_cause"] = "REFERENTIAL_INTEGRITY_ERROR"
    anomalies.loc[orphan_mask, "confidence"] = 1.0000
    anomalies.loc[orphan_mask, "anomaly_score"] = np.minimum(anomalies.loc[orphan_mask, "anomaly_score"], -0.2400)

    drift_mask = anomalies["has_schema_drift"] == True
    anomalies.loc[drift_mask, "predicted_root_cause"] = "SCHEMA_DRIFT"
    anomalies.loc[drift_mask, "confidence"] = 1.0000
    anomalies.loc[drift_mask, "anomaly_score"] = np.minimum(anomalies.loc[drift_mask, "anomaly_score"], -0.2600)

    return anomalies


def run_rca(db_uri: str | None = None) -> pd.DataFrame:
    target_uri = db_uri or os.getenv("DB_URI", DEFAULT_DB_URI)
    engine = create_engine(target_uri)
    metrics_df = load_metrics(engine)
    latest_ts = metrics_df["measured_at"].max() if not metrics_df.empty else None
    anomalies = detect_active_anomalies(metrics_df)

    if anomalies.empty:
        save_rca_reports(engine, pd.DataFrame(), measured_at=latest_ts)
        print("Analiz tamamlandı: Aktif anomali bulunamadı (Sistem Sağlıklı).")
        return pd.DataFrame()

    clf = train_root_cause_classifier()
    nb_input = anomalies[NB_FEATURES].copy()
    nb_input["duplicate_ratio"] = anomalies["duplicate_delta"]
    probs = clf.predict_proba(nb_input)
    anomalies["predicted_root_cause"] = clf.classes_[np.argmax(probs, axis=1)]
    anomalies["confidence"] = np.max(probs, axis=1).round(4)

    anomalies = apply_deterministic_rules(anomalies)

    # Denetimli sınıflandırıcının HEALTHY bulduğu ve kural/şema ihlali olmayan satırları ele
    anomalies = anomalies[anomalies["predicted_root_cause"] != "HEALTHY"].reset_index(drop=True)
    if anomalies.empty:
        save_rca_reports(engine, pd.DataFrame(), measured_at=latest_ts)
        print("Analiz tamamlandı: Aktif anomali bulunamadı (Sistem Sağlıklı).")
        return pd.DataFrame()

    anomalies["full_table"] = anomalies["layer_name"] + "." + anomalies["table_name"]

    gt_df = load_ground_truth(engine)
    gt_map = dict(zip(gt_df["affected_table"], gt_df["expected_root_cause"]))
    anomalies["expected_root_cause"] = anomalies["full_table"].map(gt_map).astype("object").fillna("UNKNOWN")
    anomalies["is_match"] = anomalies["predicted_root_cause"] == anomalies["expected_root_cause"]
    anomalies["ai_explanation"] = attach_gemini_explanations(anomalies)

    save_rca_reports(engine, anomalies, measured_at=latest_ts)

    print("\n=== NAIVE BAYES + GEMINI KÖK NEDEN ANALİZİ (RCA) SONUÇLARI ===")
    cols = ["full_table", "column_name", "anomaly_score", "predicted_root_cause", "confidence", "expected_root_cause", "is_match"]
    print(anomalies[cols].to_string(index=False))
    return anomalies


if __name__ == "__main__":
    run_rca()
