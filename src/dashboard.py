import json
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv(override=True)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_URI = os.getenv("DB_URI", "postgresql+psycopg2://datauser:datapass@localhost:5433/enterprise_dwh")

st.set_page_config(
    page_title="Kurumsal Veri Ambarı (6 Şema) — DQ & RCA Gözlemlenebilirlik Paneli",
    page_icon="🛡️",
    layout="wide",
)


@st.cache_resource
def get_engine(uri: str):
    return create_engine(uri, pool_pre_ping=True)


def table_exists(engine, schema: str, table: str) -> bool:
    q = text("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = :schema AND table_name = :table
        )
    """)
    with engine.connect() as conn:
        return bool(conn.execute(q, {"schema": schema, "table": table}).scalar())


def load_metrics_df(engine) -> pd.DataFrame:
    if not table_exists(engine, "quality", "data_quality_metrics"):
        return pd.DataFrame()
    q = text("""
        SELECT measured_at,
               layer_name,
               table_name,
               layer_name || '.' || table_name AS full_table,
               COALESCE(column_name, '-') AS column_name,
               row_count,
               null_ratio,
               duplicate_ratio,
               freshness_delay_minutes,
               COALESCE(orphan_ratio, 0) AS orphan_ratio,
               COALESCE(rule_violation_ratio, 0) AS rule_violation_ratio,
               schema_hash
        FROM quality.data_quality_metrics
        ORDER BY measured_at DESC, layer_name, table_name
    """)
    df = pd.read_sql(q, engine)
    if not df.empty:
        df["measured_at"] = pd.to_datetime(df["measured_at"])
        for col in [
            "row_count",
            "null_ratio",
            "duplicate_ratio",
            "freshness_delay_minutes",
            "orphan_ratio",
            "rule_violation_ratio",
        ]:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    return df


def load_rca_df(engine) -> pd.DataFrame:
    if not table_exists(engine, "quality", "rca_reports"):
        return pd.DataFrame()
    q = text("""
        SELECT id, analyzed_at, measured_at, full_table, column_name,
               anomaly_score, predicted_root_cause, confidence,
               expected_root_cause, is_match, ai_explanation
        FROM quality.rca_reports
        ORDER BY anomaly_score ASC, id ASC
    """)
    df = pd.read_sql(q, engine)
    if not df.empty:
        df["anomaly_score"] = pd.to_numeric(df["anomaly_score"], errors="coerce")
        df["confidence"] = pd.to_numeric(df["confidence"], errors="coerce")
    return df


def load_reconciliation_df(engine) -> pd.DataFrame:
    if not table_exists(engine, "dm", "layer_reconciliation_mart"):
        return pd.DataFrame()
    q = text("""
        SELECT checked_at, raw_order_count, ods_order_count, dwh_fact_count,
               quarantined_count, ods_total_amount, dwh_total_amount,
               amount_diff, reconciliation_status
        FROM dm.layer_reconciliation_mart
        ORDER BY checked_at DESC
    """)
    return pd.read_sql(q, engine)


def load_quarantine_df(engine) -> pd.DataFrame:
    if not table_exists(engine, "quality", "quarantine_records"):
        return pd.DataFrame()
    q = text("""
        SELECT id, quarantined_at, source_table, record_key, rejection_reason, raw_payload
        FROM quality.quarantine_records
        ORDER BY id DESC
        LIMIT 500
    """)
    return pd.read_sql(q, engine)


def load_test_logs_df(engine) -> pd.DataFrame:
    if not table_exists(engine, "quality", "test_execution_logs"):
        return pd.DataFrame()
    q = text("""
        SELECT id, executed_at, scenario_id, scenario_name, description,
               injected_fault, expected_outcome, actual_outcome, passed,
               before_snapshot, after_snapshot, rca_summary
        FROM quality.test_execution_logs
        ORDER BY scenario_id ASC, id DESC
    """)
    return pd.read_sql(q, engine)


def load_schema_inventory_df(engine) -> pd.DataFrame:
    q = text("""
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema IN ('raw', 'staging', 'ods', 'dwh', 'dm', 'quality')
          AND table_name NOT LIKE '\\_%' ESCAPE '\\'
        ORDER BY CASE table_schema
            WHEN 'raw' THEN 1
            WHEN 'staging' THEN 2
            WHEN 'ods' THEN 3
            WHEN 'dwh' THEN 4
            WHEN 'dm' THEN 5
            WHEN 'quality' THEN 6
        END, table_name
    """)
    rows = []
    with engine.connect() as conn:
        for schema, tbl in conn.execute(q):
            cnt = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{tbl}")).scalar()
            rows.append({"Şema": schema, "Tablo": tbl, "Satır Sayısı": cnt})
    return pd.DataFrame(rows)


st.sidebar.title("⚙️ Kontrol Paneli")
if st.sidebar.button("🔄 Verileri Yenile", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

selected_layers = st.sidebar.multiselect(
    "Katman Filtresi",
    options=["raw", "staging", "ods", "dwh", "dm", "quality"],
    default=["raw", "staging", "ods", "dwh", "dm"],
)

engine = get_engine(DB_URI)

st.title("🛡️ Kurumsal Veri Ambarı (6 Şema) — DQ & RCA Gözlemlenebilirlik Paneli")
st.caption("`raw → staging → ods → dwh → dm → quality` • Mutabakat • Karantina • Isolation Forest + Naive Bayes + Gemini RCA • Pytest Senaryoları")

metrics_df = load_metrics_df(engine)
rca_df = load_rca_df(engine)
recon_df = load_reconciliation_df(engine)
quarantine_df = load_quarantine_df(engine)
test_logs_df = load_test_logs_df(engine)

latest_recon = recon_df.iloc[0] if not recon_df.empty else None
recon_status = latest_recon["reconciliation_status"] if latest_recon is not None else "BİLİNMİYOR"
quarantined_cnt = int(latest_recon["quarantined_count"]) if latest_recon is not None else len(quarantine_df)
active_anomalies_cnt = len(rca_df)
max_delay = float(metrics_df["freshness_delay_minutes"].max()) if not metrics_df.empty else 0.0

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Aktif Anomali (RCA)", active_anomalies_cnt)
c2.metric("Katman Mutabakatı", recon_status)
c3.metric("Karantina Kaydı", f"{quarantined_cnt:,}")
c4.metric("Maks. Gecikme (dk)", f"{max_delay:.2f}")
c5.metric("Geçen Senaryo", f"{int(test_logs_df['passed'].sum())}/{len(test_logs_df)}" if not test_logs_df.empty else "0/0")

st.divider()

tab1, tab2, tab3, tab4 = st.tabs([
    "🚨 Kök Neden Analizi (RCA)",
    "📊 Kalite Metrikleri & 6 Şema",
    "🚧 Mutabakat & Karantina",
    "🧪 Kaos Testleri (BEFORE / AFTER)",
])

with tab1:
    st.subheader("Tespit Edilen Anomaliler ve Kök Neden Sınıflandırması")
    if rca_df.empty:
        st.success("Aktif anomali bulunamadı. Tüm izlenen katman ve tablolar sağlıklı durumda.")
    else:
        display_cols = [
            "full_table", "column_name", "anomaly_score",
            "predicted_root_cause", "confidence", "expected_root_cause", "is_match",
        ]
        st.dataframe(rca_df[display_cols], use_container_width=True, hide_index=True)

        st.subheader("Teknik Kök Neden Açıklamaları ve Aksiyon Önerileri")
        for _, row in rca_df.iterrows():
            st.info(
                f"**{row['full_table']}** (`{row['column_name']}`) — **{row['predicted_root_cause']}** "
                f"(Güven: %{float(row['confidence']) * 100:.1f} | Skor: `{row['anomaly_score']}`)\n\n"
                f"{row['ai_explanation']}"
            )

with tab2:
    st.subheader("Katman Bazlı Veri Kalitesi Metrikleri")
    if metrics_df.empty:
        st.warning("Henüz `quality.data_quality_metrics` kaydı bulunmuyor.")
    else:
        filtered_metrics = (
            metrics_df[metrics_df["layer_name"].isin(selected_layers)]
            if selected_layers
            else metrics_df
        )
        latest_ts = filtered_metrics["measured_at"].max() if not filtered_metrics.empty else None
        latest_metrics = (
            filtered_metrics[filtered_metrics["measured_at"] == latest_ts]
            if latest_ts is not None
            else pd.DataFrame()
        )

        st.dataframe(
            latest_metrics[[
                "measured_at", "full_table", "column_name", "row_count",
                "null_ratio", "duplicate_ratio", "freshness_delay_minutes",
                "orphan_ratio", "rule_violation_ratio", "schema_hash",
            ]],
            use_container_width=True,
            hide_index=True,
        )

        ch1, ch2 = st.columns(2)
        with ch1:
            fig_null = px.bar(
                latest_metrics,
                x="full_table",
                y=["null_ratio", "duplicate_ratio", "orphan_ratio", "rule_violation_ratio"],
                barmode="group",
                title="Son Ölçümde Oransal Kalite Metrikleri",
            )
            st.plotly_chart(fig_null, use_container_width=True)

        with ch2:
            trend_df = (
                filtered_metrics.groupby(["measured_at", "full_table"], as_index=False)["row_count"]
                .max()
                .sort_values("measured_at")
            )
            fig_rows = px.line(
                trend_df,
                x="measured_at",
                y="row_count",
                color="full_table",
                markers=True,
                title="Zaman İçinde Tablo Satır Hacmi Trendi",
            )
            st.plotly_chart(fig_rows, use_container_width=True)

    st.subheader("6 Şemalı Veri Ambarı Canlı Tablo Envanteri")
    inv_df = load_schema_inventory_df(engine)
    st.dataframe(inv_df, use_container_width=True, hide_index=True)

with tab3:
    st.subheader("Katmanlar Arası Mutabakat (`dm.layer_reconciliation_mart`)")
    if recon_df.empty:
        st.info("Mutabakat kaydı bulunamadı.")
    else:
        st.dataframe(recon_df, use_container_width=True, hide_index=True)

    st.subheader("Karantinaya Alınan Kayıtlar (`quality.quarantine_records`)")
    if quarantine_df.empty:
        st.success("Karantinada bekleyen hatalı kayıt bulunmuyor.")
    else:
        st.dataframe(quarantine_df, use_container_width=True, hide_index=True)

with tab4:
    st.subheader("Pytest Senaryo Sonuçları (`TC-01` – `TC-08`)")
    md_report_path = PROJECT_ROOT / "reports" / "test_scenarios_report.md"
    if md_report_path.exists():
        st.caption(f"Rapor dosyası: `{md_report_path}`")

    if test_logs_df.empty:
        st.info("Henüz `quality.test_execution_logs` kaydı yok. `pytest -v` çalıştırıldığında sonuçlar buraya düşer.")
    else:
        summary_cols = [
            "scenario_id", "scenario_name", "passed",
            "injected_fault", "expected_outcome", "actual_outcome", "executed_at",
        ]
        st.dataframe(test_logs_df[summary_cols], use_container_width=True, hide_index=True)

        selected_sc = st.selectbox(
            "BEFORE / AFTER Detayını İncele",
            options=test_logs_df["scenario_id"].unique().tolist(),
        )
        sc_row = test_logs_df[test_logs_df["scenario_id"] == selected_sc].iloc[0]

        st.markdown(f"**Açıklama:** {sc_row['description']}")
        st.markdown(f"**RCA Özeti:** {sc_row['rca_summary']}")

        col_b, col_a = st.columns(2)
        with col_b:
            st.markdown("#### Test Öncesi (BEFORE)")
            before_raw = sc_row["before_snapshot"]
            before_data = json.loads(before_raw) if isinstance(before_raw, str) else (before_raw or [])
            st.dataframe(pd.DataFrame(before_data), use_container_width=True, hide_index=True)

        with col_a:
            st.markdown("#### Test Sonrası (AFTER)")
            after_raw = sc_row["after_snapshot"]
            after_data = json.loads(after_raw) if isinstance(after_raw, str) else (after_raw or [])
            st.dataframe(pd.DataFrame(after_data), use_container_width=True, hide_index=True)