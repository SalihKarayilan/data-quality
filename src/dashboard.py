import json
import os
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

SRC_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SRC_DIR.parent
if str(SRC_DIR) not in sys.path:
    sys.path.append(str(SRC_DIR))

from demo_operations import (
    DEMO_FAULT_SCENARIOS,
    inject_demo_fault_and_analyze,
    reset_system_to_healthy,
)
from root_cause_analysis import run_rca

load_dotenv(override=True)

DB_URI = os.getenv("DB_URI", "postgresql+psycopg2://datauser:datapass@localhost:5433/enterprise_dwh")

RECON_BADGE_STYLES = {
    "MATCHED": ("#15803d", "#dcfce7", "🟢 MATCHED"),
    "QUARANTINED_DIFF": ("#c2410c", "#ffedd5", "🟠 QUARANTINED_DIFF"),
    "MISMATCH": ("#b91c1c", "#fee2e2", "🔴 MISMATCH"),
}

st.set_page_config(
    page_title="6 Katmanlı DWH — Data Quality & RCA Observability",
    page_icon="🛡️",
    layout="wide",
)


@st.cache_resource
def get_engine(uri: str):
    return create_engine(uri, pool_pre_ping=True)


def render_status_badge(status: str) -> str:
    """Reconciliation durumu için renkli HTML durum rozeti üretir."""
    fg, bg, label = RECON_BADGE_STYLES.get(status, ("#374151", "#f3f4f6", f"⚪ {status}"))
    return (
        f"<span style='display:inline-block;padding:4px 12px;border-radius:999px;"
        f"font-weight:700;font-size:0.85rem;color:{fg};background-color:{bg};"
        f"border:1px solid {fg}40;'>{label}</span>"
    )


def style_reconciliation_status(val: str) -> str:
    """Reconciliation tablosu için hücre stilini döndürür."""
    fg, bg, _ = RECON_BADGE_STYLES.get(str(val), ("#374151", "#f3f4f6", ""))
    return f"color: {fg}; background-color: {bg}; font-weight: 700;"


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
        ORDER BY measured_at DESC, anomaly_score ASC, id ASC
    """)
    df = pd.read_sql(q, engine)
    if not df.empty:
        df["measured_at"] = pd.to_datetime(df["measured_at"])
        df["analyzed_at"] = pd.to_datetime(df["analyzed_at"])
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


engine = get_engine(DB_URI)

st.sidebar.title("⚙️ Kontrol Paneli")
if st.sidebar.button("🔄 Verileri Yenile", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

selected_layers = st.sidebar.multiselect(
    "Katman Filtresi",
    options=["raw", "staging", "ods", "dwh", "dm", "quality"],
    default=["raw", "staging", "ods", "dwh", "dm"],
)

st.sidebar.divider()
st.sidebar.subheader("🎛️ Operasyonel Demo Kontrolleri")

selected_fault_label = st.sidebar.selectbox(
    "Örnek Arıza Senaryosu",
    options=list(DEMO_FAULT_SCENARIOS.keys()),
)

if st.sidebar.button("💉 Örnek Arıza Enjekte Et", use_container_width=True, type="primary"):
    with st.spinner("Arıza enjekte ediliyor, ETL ve ML RCA çalıştırılıyor..."):
        try:
            feedback = inject_demo_fault_and_analyze(
                engine, DB_URI, DEMO_FAULT_SCENARIOS[selected_fault_label]
            )
            st.session_state["op_feedback"] = ("warning", feedback)
            st.rerun()
        except Exception as exc:
            st.session_state["op_feedback"] = ("error", f"Arıza enjeksiyonu başarısız: {exc}")

if st.sidebar.button("🧠 RCA Analizini Yeniden Çalıştır", use_container_width=True):
    with st.spinner("Isolation Forest + Naive Bayes + Gemini RCA çalıştırılıyor..."):
        try:
            res = run_rca(db_uri=DB_URI)
            st.session_state["op_feedback"] = (
                "info",
                f"RCA yeniden çalıştırıldı. Son ölçümde aktif anomali sayısı: {len(res)}.",
            )
            st.rerun()
        except Exception as exc:
            st.session_state["op_feedback"] = ("error", f"RCA çalıştırma hatası: {exc}")

if st.sidebar.button("🧹 Sistemi Temizle (Baseline)", use_container_width=True):
    with st.spinner("Veri ambarı temiz sentetik baseline durumuna döndürülüyor..."):
        try:
            feedback = reset_system_to_healthy(engine, DB_URI)
            st.session_state["op_feedback"] = ("success", feedback)
            st.rerun()
        except Exception as exc:
            st.session_state["op_feedback"] = ("error", f"Temizleme hatası: {exc}")

st.title("🛡️ 6 Katmanlı DWH — Data Quality & RCA Observability")
st.caption(
    "`raw → staging → ods → dwh → dm → quality` • Reconciliation • Quarantine • "
    "Isolation Forest + Naive Bayes + Gemini RCA • Chaos Testing"
)

if "op_feedback" in st.session_state:
    level, msg = st.session_state.pop("op_feedback")
    getattr(st, level)(msg)

metrics_df = load_metrics_df(engine)
rca_all_df = load_rca_df(engine)
recon_df = load_reconciliation_df(engine)
quarantine_df = load_quarantine_df(engine)
test_logs_df = load_test_logs_df(engine)

latest_metric_ts = metrics_df["measured_at"].max() if not metrics_df.empty else None
if latest_metric_ts is not None and not rca_all_df.empty:
    active_rca_df = rca_all_df[rca_all_df["measured_at"] == latest_metric_ts].copy()
else:
    active_rca_df = rca_all_df.copy()

latest_recon = recon_df.iloc[0] if not recon_df.empty else None
recon_status = latest_recon["reconciliation_status"] if latest_recon is not None else "BİLİNMİYOR"
quarantined_cnt = int(latest_recon["quarantined_count"]) if latest_recon is not None else len(quarantine_df)
active_anomalies_cnt = len(active_rca_df)
latest_metrics_all = (
    metrics_df[metrics_df["measured_at"] == latest_metric_ts]
    if latest_metric_ts is not None
    else pd.DataFrame()
)
max_delay = (
    float(latest_metrics_all["freshness_delay_minutes"].max())
    if not latest_metrics_all.empty
    else 0.0
)

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Aktif Anomali (Son Koşu)", active_anomalies_cnt)
with c2:
    st.markdown("**Layer Reconciliation**")
    st.markdown(render_status_badge(recon_status), unsafe_allow_html=True)
c3.metric("Quarantine Kaydı", f"{quarantined_cnt:,}")
c4.metric("Max Freshness Delay (dk)", f"{max_delay:.2f}")
c5.metric(
    "Geçen Senaryo",
    f"{int(test_logs_df['passed'].sum())}/{len(test_logs_df)}" if not test_logs_df.empty else "0/0",
)

st.divider()

tab1, tab2, tab3, tab4 = st.tabs([
    "🚨 Kök Neden Analizi (RCA)",
    "📊 DQ Metrikleri & DWH Envanteri",
    "⚖️ Reconciliation & Quarantine",
    "🧪 Chaos Test Senaryoları",
])

with tab1:
    st.subheader("Tespit Edilen Anomaliler ve Kök Neden Sınıflandırması")

    run_options = ["En Son Koşu (Aktif Durum)"]
    run_ts_map = {}
    if not rca_all_df.empty:
        run_counts = (
            rca_all_df.groupby("measured_at", as_index=False)
            .agg(anomali_sayisi=("id", "count"), analiz_zamani=("analyzed_at", "max"))
            .sort_values("measured_at", ascending=False)
        )
        for _, r in run_counts.iterrows():
            ts_val = r["measured_at"]
            label = f"{ts_val.strftime('%Y-%m-%d %H:%M:%S')} ({int(r['anomali_sayisi'])} anomali)"
            run_options.append(label)
            run_ts_map[label] = ts_val
        run_options.append("Tüm Geçmiş Koşular")

    col_flt1, col_flt2 = st.columns([2, 1])
    with col_flt1:
        selected_run = st.selectbox(
            "Geçmiş RCA Koşusu Filtresi (`quality.rca_reports`)",
            options=run_options,
            index=0,
        )
    with col_flt2:
        cause_choices = (
            sorted(rca_all_df["predicted_root_cause"].dropna().unique().tolist())
            if not rca_all_df.empty
            else []
        )
        selected_causes = st.multiselect(
            "Kök Neden Sınıfı Filtresi",
            options=cause_choices,
            default=cause_choices,
        )

    if selected_run == "En Son Koşu (Aktif Durum)":
        rca_view_df = active_rca_df.copy()
    elif selected_run == "Tüm Geçmiş Koşular":
        rca_view_df = rca_all_df.copy()
    else:
        rca_view_df = rca_all_df[rca_all_df["measured_at"] == run_ts_map[selected_run]].copy()

    if selected_causes and not rca_view_df.empty:
        rca_view_df = rca_view_df[rca_view_df["predicted_root_cause"].isin(selected_causes)]

    if rca_view_df.empty:
        if selected_run == "En Son Koşu (Aktif Durum)":
            st.success("Son koşuda aktif anomali bulunamadı. Tüm izlenen katman ve tablolar sağlıklı durumda.")
            if not rca_all_df.empty:
                st.caption(
                    f"Geçmiş koşularda kayıtlı {len(rca_all_df)} anomali kaydını görmek için yukarıdaki "
                    "geçmiş koşu filtresini kullanabilirsiniz."
                )
        else:
            st.info("Seçilen filtreye uygun RCA kaydı bulunamadı.")
    else:
        display_cols = [
            "measured_at", "full_table", "column_name", "anomaly_score",
            "predicted_root_cause", "confidence", "expected_root_cause", "is_match",
        ]
        st.dataframe(rca_view_df[display_cols], use_container_width=True, hide_index=True)

        st.subheader("Teknik Kök Neden Açıklamaları ve Aksiyon Önerileri")
        for _, row in rca_view_df.iterrows():
            st.info(
                f"**{row['full_table']}** (`{row['column_name']}`) — **{row['predicted_root_cause']}** "
                f"(Güven: %{float(row['confidence']) * 100:.1f} | Skor: `{row['anomaly_score']}` | "
                f"Ölçüm: `{row['measured_at']}`)\n\n"
                f"{row['ai_explanation']}"
            )

with tab2:
    st.subheader("Katman Bazlı Data Quality Metrikleri")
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

    st.subheader("6 Katmanlı DWH Tablo Envanteri")
    inv_df = load_schema_inventory_df(engine)
    st.dataframe(inv_df, use_container_width=True, hide_index=True)

with tab3:
    st.subheader("Layer Reconciliation (`dm.layer_reconciliation_mart`)")
    if recon_df.empty:
        st.info("Reconciliation kaydı bulunamadı.")
    else:
        st.markdown(
            f"**Güncel Reconciliation Durumu:** {render_status_badge(recon_status)}",
            unsafe_allow_html=True,
        )
        st.caption(
            "Durum Rozeti Açıklaması: 🟢 `MATCHED` (Katmanlar tam uyumlu) • "
            "🟠 `QUARANTINED_DIFF` (Hatalı kayıtlar quarantine'a ayrıldı) • "
            "🔴 `MISMATCH` (Beklenmeyen satır/tutar farkı)"
        )
        styled_recon = recon_df.style.map(
            style_reconciliation_status,
            subset=["reconciliation_status"],
        )
        st.dataframe(styled_recon, use_container_width=True, hide_index=True)

    st.subheader("Quarantine Kayıtları (`quality.quarantine_records`)")
    if quarantine_df.empty:
        st.success("Quarantine'da bekleyen hatalı kayıt bulunmuyor.")
    else:
        st.dataframe(quarantine_df, use_container_width=True, hide_index=True)

with tab4:
    st.subheader("Chaos & Regresyon Test Sonuçları (`TC-01` – `TC-08`)")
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