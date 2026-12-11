"""Local AID data pipeline operations dashboard."""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st
import yaml

from src.pipeline import run as run_pipeline
from src.monitoring.freshness import freshness_report


ROOT = Path(__file__).resolve().parent
CONFIG_PATH = ROOT / "config/config.yaml"
CONFIG = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) if CONFIG_PATH.exists() else {}
DATABASE = ROOT / CONFIG.get("database_file", "data/warehouse.duckdb")
LATEST_RUN = ROOT / "data/gold/latest_run.json"
QUARANTINE = ROOT / "data/silver/quarantine.parquet"
SLA_MINUTES = int(CONFIG.get("sla_minutes", 120))

st.set_page_config(
    page_title="AID | Data Operations",
    page_icon=":material/monitoring:",
    layout="wide",
)


@st.cache_data(ttl=60, max_entries=3)
def load_dashboard_data(database_path: str, quarantine_path: str, latest_run_path: str) -> dict:
    """Load small aggregated Gold views, audit rows, and reason-coded quarantine."""
    result = {"daily": pd.DataFrame(), "history": pd.DataFrame(), "quarantine": pd.DataFrame(), "metrics": None}
    db_path = Path(database_path)
    if db_path.exists():
        with duckdb.connect(str(db_path), read_only=True) as connection:
            tables = {row[0] for row in connection.execute("SHOW TABLES").fetchall()}
            if "fact_transactions" in tables:
                result["daily"] = connection.execute("""
                    SELECT CAST(transaction_date AS DATE) AS event_date,
                           currency, transaction_status,
                           COUNT(*) AS transaction_count,
                           SUM(amount) AS amount_total
                    FROM fact_transactions
                    GROUP BY 1, 2, 3
                    ORDER BY 1, 2, 3
                """).df()
            if "pipeline_runs" in tables:
                result["history"] = connection.execute("""
                    SELECT run_id, started_at, success, gold_fact_rows,
                           quarantined_transactions, changed_source_transactions,
                           processing_latency_seconds
                    FROM pipeline_runs
                    QUALIFY row_number() OVER (PARTITION BY run_id ORDER BY started_at DESC) = 1
                    ORDER BY started_at DESC
                    LIMIT 100
                """).df()
    run_path = Path(latest_run_path)
    if run_path.exists():
        result["metrics"] = json.loads(run_path.read_text(encoding="utf-8"))
    quarantine_file = Path(quarantine_path)
    if quarantine_file.exists():
        columns = ["transaction_id", "amount", "currency", "dq_status", "dq_reasons"]
        result["quarantine"] = pd.read_parquet(quarantine_file, columns=columns)
    return result


def format_time(value: object) -> str:
    if value is None or pd.isna(value):
        return "Belum tersedia"
    parsed = pd.to_datetime(value, errors="coerce", utc=True)
    return "Belum tersedia" if pd.isna(parsed) else parsed.strftime("%d %b %Y, %H:%M UTC")


def render_status(metrics: dict | None) -> None:
    if not metrics:
        st.warning("Belum ada hasil pipeline. Jalankan pipeline untuk membangun data dashboard.")
        return
    try:
        status = freshness_report(LATEST_RUN, sla_minutes=SLA_MINUTES)["status"]
    except (KeyError, ValueError, OSError):
        status = "PIPELINE_FAILED" if not metrics.get("success") else "UNKNOWN"
    labels = {
        "OK": ("Data terbaru", "green"),
        "SOURCE_STALE": ("Sumber belum diperbarui", "orange"),
        "PIPELINE_STALE": ("Pipeline belum berhasil baru-baru ini", "red"),
        "PIPELINE_FAILED": ("Pipeline gagal", "red"),
    }
    label, color = labels.get(status, ("Status belum diketahui", "gray"))
    st.badge(label, color=color, icon=":material/monitoring:")
    if status == "SOURCE_STALE":
        st.caption("Snapshot ini memiliki updated_at lama. Tanpa metadata waktu kedatangan sumber, dashboard tidak dapat membedakan keterlambatan sumber dari periode tanpa transaksi baru.")
    elif status in {"PIPELINE_STALE", "PIPELINE_FAILED"}:
        st.caption("Periksa riwayat run dan marker kegagalan sebelum menggunakan data untuk pelaporan.")


st.title(":material/monitoring: AID | Data operations")
st.caption("Status pipeline, freshness, kualitas data, dan keluaran analitik dari workbook studi kasus.")

with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
    st.caption(f"Database: `{DATABASE.name}` · SLO freshness: {SLA_MINUTES} menit")
    if st.button("Jalankan pipeline", type="primary", icon=":material/play_arrow:"):
        try:
            with st.spinner("Menjalankan pipeline dan memperbarui target DuckDB..."):
                run_pipeline(root=ROOT)
            st.cache_data.clear()
            st.session_state["pipeline_notice"] = "Pipeline selesai. Ringkasan dashboard sudah diperbarui."
            st.rerun()
        except Exception as error:
            st.error(f"Pipeline gagal: {error}")

notice = st.session_state.pop("pipeline_notice", None)
if notice:
    st.success(notice)

try:
    dashboard = load_dashboard_data(str(DATABASE), str(QUARANTINE), str(LATEST_RUN))
except Exception as error:
    st.error(f"Tidak dapat membaca output pipeline: {error}")
    st.stop()

metrics = dashboard["metrics"]
render_status(metrics)

if not metrics:
    st.stop()

source_rows = metrics.get("source_rows", {})
deduplicated = metrics.get("deduplicated_rows", {})
with st.container(horizontal=True):
    st.metric("Baris transaksi sumber", f"{source_rows.get('transactions', 0):,}", border=True)
    st.metric("ID transaksi kanonis", f"{deduplicated.get('transactions', 0):,}", border=True)
    st.metric("Fakta Gold", f"{metrics.get('gold_fact_rows', 0):,}", border=True)
    st.metric("Karantina", f"{metrics.get('quarantined_transactions', 0):,}", border=True)
    st.metric("Perubahan transaksi", f"{metrics.get('changed_source_transactions', 0):,}", border=True)

st.caption(
    f"Run {metrics.get('run_id', '-')[:8]} · selesai {format_time(metrics.get('finished_at'))} · "
    f"durasi {metrics.get('processing_latency_seconds', 0):.2f} detik · "
    f"watermark {format_time(metrics.get('watermark_after'))}"
)

daily = dashboard["daily"].copy()
quarantine = dashboard["quarantine"].copy()
if daily.empty:
    st.info("Belum ada fakta Gold untuk ditampilkan.")
else:
    daily["event_date"] = pd.to_datetime(daily["event_date"]).dt.date
    min_date, max_date = daily["event_date"].min(), daily["event_date"].max()
    with st.sidebar:
        st.subheader("Filter laporan")
        date_range = st.date_input("Rentang tanggal transaksi", value=(min_date, max_date), min_value=min_date, max_value=max_date)
        currencies = sorted(daily.currency.dropna().unique().tolist())
        selected_currencies = st.multiselect("Mata uang", currencies, default=currencies)
        statuses = sorted(daily.transaction_status.dropna().unique().tolist())
        selected_statuses = st.multiselect("Status transaksi", statuses, default=statuses)
        st.caption("Nominal ditampilkan terpisah per mata uang; IDR dan USD tidak dijumlahkan bersama.")

    if isinstance(date_range, tuple) and len(date_range) == 2:
        start_date, end_date = date_range
    else:
        start_date = end_date = date_range
    filtered = daily[
        daily.event_date.between(start_date, end_date)
        & daily.currency.isin(selected_currencies)
        & daily.transaction_status.isin(selected_statuses)
    ].copy()

    chart_col, table_col = st.columns([1.5, 1], gap="large")
    with chart_col:
        with st.container(border=True):
            st.subheader("Aktivitas transaksi harian")
            if filtered.empty:
                st.info("Tidak ada data untuk filter yang dipilih.")
            else:
                st.line_chart(filtered, x="event_date", y="transaction_count", color="currency")
                st.caption("Jumlah transaksi per mata uang. Filter status diterapkan; tidak ada total lintas mata uang.")
    with table_col:
        with st.container(border=True):
            st.subheader("Nominal Gold menurut mata uang")
            if filtered.empty:
                st.info("Tidak ada data untuk filter yang dipilih.")
            else:
                by_currency = filtered.groupby("currency", as_index=False).agg(
                    transactions=("transaction_count", "sum"), amount_total=("amount_total", "sum")
                )
                by_currency["amount_total"] = by_currency.amount_total.map(float)
                st.dataframe(
                    by_currency,
                    hide_index=True,
                    column_config={
                        "currency": st.column_config.TextColumn("Mata uang"),
                        "transactions": st.column_config.NumberColumn("Transaksi", format="%d"),
                        "amount_total": st.column_config.NumberColumn("Nominal (unit sumber)", format="%.2f"),
                    },
                )

q_col, run_col = st.columns([1, 1.35], gap="large")
with q_col:
    with st.container(border=True):
        st.subheader("Alasan karantina")
        if quarantine.empty:
            st.caption("Tidak ada baris karantina.")
        else:
            reasons = quarantine.dq_reasons.fillna("").str.split("|").explode()
            reasons = reasons[reasons.ne("")].value_counts().rename_axis("reason").reset_index(name="rows")
            st.bar_chart(reasons, x="reason", y="rows")
            st.caption("Satu transaksi dapat memiliki lebih dari satu alasan.")

with run_col:
    with st.container(border=True):
        st.subheader("Riwayat pipeline")
        history = dashboard["history"]
        if history.empty:
            st.caption("Belum ada riwayat audit di DuckDB.")
        else:
            history = history.copy()
            history["started_at"] = pd.to_datetime(history.started_at, errors="coerce", utc=True)
            history = history.rename(columns={
                "run_id": "Run ID", "started_at": "Mulai UTC", "success": "Berhasil",
                "gold_fact_rows": "Fakta Gold", "quarantined_transactions": "Karantina",
                "changed_source_transactions": "Transaksi berubah",
                "processing_latency_seconds": "Durasi (detik)",
            })
            history["Run ID"] = history["Run ID"].str.slice(0, 8)
            st.dataframe(history, hide_index=True)

with st.expander("Contoh baris karantina", icon=":material/bug_report:"):
    if quarantine.empty:
        st.caption("Tidak ada data karantina.")
    else:
        # Deliberately omit customer names, emails, phone numbers, and master attributes.
        st.dataframe(quarantine[["transaction_id", "amount", "currency", "dq_reasons"]].head(100), hide_index=True)

st.caption("Dashboard lokal untuk data studi kasus. Status SOURCE_STALE merujuk pada timestamp snapshot; bukan sinyal live feed.")
