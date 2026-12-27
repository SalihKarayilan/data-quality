import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sqlalchemy import create_engine, text

DB_URI = "postgresql+psycopg2://datauser:datapass@localhost:5433/enterprise_dwh"
FEATURE_COLS = ["row_count", "null_ratio", "duplicate_ratio", "freshness_delay_minutes"]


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
               freshness_delay_minutes
        FROM quality.data_quality_metrics
        ORDER BY measured_at ASC
    """)
    df = pd.read_sql(query, engine)
    for col in FEATURE_COLS:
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


def build_healthy_baseline(df: pd.DataFrame, min_runs: int = 15) -> pd.DataFrame:
    """Yeterli geçmiş koşu yoksa 30 günlük sağlıklı referans dağılımı sentezler."""
    group_cols = ["layer_name", "table_name", "column_name"]
    if df.groupby(group_cols).size().max() >= min_runs:
        return df

    rng = np.random.default_rng(seed=42)
    synthetic_rows = []

    for (layer_name, table_name, column_name), group in df.groupby(group_cols):
        first_ts = pd.Timestamp(group["measured_at"].min())
        base_rows = 90 if table_name == "sales_daily" else 76731
        base_null = 0.0 if table_name == "sales_daily" else 0.0095
        base_freshness = 0.0 if table_name == "sales_daily" else 2.0

        for day_offset in range(30, 0, -1):
            row_noise = rng.normal(0, base_rows * 0.005) if table_name != "sales_daily" else 0.0
            null_noise = rng.normal(0, 0.0005) if base_null > 0 else 0.0
            fresh_noise = rng.normal(0, 0.2) if base_freshness > 0 else 0.0

            synthetic_rows.append({
                "measured_at": first_ts - pd.Timedelta(days=day_offset),
                "layer_name": layer_name,
                "table_name": table_name,
                "column_name": column_name,
                "row_count": max(1, round(base_rows + row_noise)),
                "null_ratio": max(0.0, round(base_null + null_noise, 4)),
                "duplicate_ratio": 0.0,
                "freshness_delay_minutes": max(0.0, round(base_freshness + fresh_noise, 2)),
            })

    combined = pd.concat([pd.DataFrame(synthetic_rows), df], ignore_index=True)
    return combined.sort_values(group_cols + ["measured_at"]).reset_index(drop=True)


def detect_anomalies():
    """Isolation Forest ile tablo ve sütun bazlı anomalileri tespit eder."""
    engine = create_engine(DB_URI)
    metrics_df = load_metrics(engine)

    if metrics_df.empty:
        print("quality.data_quality_metrics tablosunda veri bulunamadı.")
        return

    dataset = build_healthy_baseline(metrics_df)
    group_cols = ["layer_name", "table_name", "column_name"]

    results = []
    for _, group in dataset.groupby(group_cols):
        group = group.copy()
        model = IsolationForest(
            n_estimators=100,
            contamination=0.04,
            random_state=42,
        )
        model.fit(group[FEATURE_COLS])
        group["anomaly_score"] = model.decision_function(group[FEATURE_COLS]).round(4)
        group["prediction"] = np.where(group["anomaly_score"] < -0.15, -1, 1)
        results.append(group)

    result_df = pd.concat(results, ignore_index=True)
    anomalies = result_df[result_df["prediction"] == -1].sort_values(
        ["measured_at", "layer_name", "table_name"], ascending=[False, True, True]
    )

    print("\n=== ISOLATION FOREST ANOMALİ TESPİT SONUÇLARI ===")
    if anomalies.empty:
        print("Anomali tespit edilmedi.")
    else:
        display_cols = [
            "measured_at",
            "layer_name",
            "table_name",
            "column_name",
            "anomaly_score",
        ] + FEATURE_COLS
        print(anomalies[display_cols].to_string(index=False))

    print("\n=== REFERANS KAYITLAR (GROUND TRUTH - injected_incidents) ===")
    gt_df = load_ground_truth(engine)
    print(gt_df.to_string(index=False))


if __name__ == "__main__":
    detect_anomalies()