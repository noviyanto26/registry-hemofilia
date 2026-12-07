# 07_rekap_propinsi.py
import os
import io
import pandas as pd
import streamlit as st
from typing import Callable
from sqlalchemy import create_engine, text
import matplotlib.pyplot as plt

# =========================
# KONFIGURASI HALAMAN
# =========================
st.set_page_config(
    page_title="Rekapitulasi Pasien per Provinsi",
    page_icon="📊",
    layout="wide"
)
st.title("📊 Rekapitulasi Jumlah Pasien per Provinsi")
st.markdown(
    "Halaman ini menampilkan **rekapitulasi jumlah pasien per provinsi** "
    "berdasarkan kolom `province` pada tabel **pwh.patients**."
)

# =========================
# UTIL KONEKSI (dual-mode)
# =========================
def _build_query_runner() -> Callable[[str], pd.DataFrame]:
    """
    Mencoba koneksi via st.connection (Streamlit native) terlebih dahulu.
    Jika gagal, fallback ke SQLAlchemy engine standar menggunakan DATABASE_URL.
    """
    try:
        conn = st.connection("postgresql", type="sql")
        def _run_query_streamlit(sql: str) -> pd.DataFrame:
            return conn.query(sql, ttl=0)
        _ = _run_query_streamlit("SELECT 1 as ok;")
        return _run_query_streamlit
    except Exception:
        pass

    db_url = st.secrets.get("DATABASE_URL", os.getenv("DATABASE_URL", ""))
    if not db_url:
        st.error("❌ Koneksi DB tidak dikonfigurasi. Set 'connections.postgresql' di secrets.toml atau 'DATABASE_URL' di secrets.")
        st.stop()

    engine = create_engine(db_url, pool_pre_ping=True)

    def _run_query_engine(sql: str) -> pd.DataFrame:
        with engine.connect() as con:
            return pd.read_sql(text(sql), con)

    try:
        _ = _run_query_engine("SELECT 1 as ok;")
    except Exception as e:
        st.error(f"Gagal koneksi ke Database: {e}")
        st.stop()

    return _run_query_engine

run_query = _build_query_runner()

# =========================
# DATA REKAP
# =========================
def load_rekap_provinsi() -> pd.DataFrame:
    """
    Mengambil seluruh jumlah pasien per provinsi tanpa pemotongan Top-N
    agar total agregasi identik dengan jumlah keseluruhan baris di pwh.patients.
    """
    sql = """
        SELECT
            COALESCE(NULLIF(TRIM(province::text), ''), 'Tanpa Provinsi') AS provinsi,
            COUNT(*)::int AS jumlah_pasien
        FROM
            pwh.patients
        GROUP BY
            1
        ORDER BY
            jumlah_pasien DESC, provinsi ASC;
    """
    df = run_query(sql)

    if not df.empty:
        df["provinsi"] = df["provinsi"].astype(str).str.strip()
        total = int(df["jumlah_pasien"].sum())
        df["persentase"] = (df["jumlah_pasien"] / total * 100).round(2) if total > 0 else 0.0
    else:
        df = pd.DataFrame(columns=["provinsi", "jumlah_pasien", "persentase"])

    return df.rename(columns={
        "provinsi": "Provinsi",
        "jumlah_pasien": "Jumlah Pasien",
        "persentase": "Persentase"
    })

# =========================
# PLOTTING
# =========================
def plot_bar_with_labels(df: pd.DataFrame) -> plt.Figure:
    """
    Membuat bar chart dengan label jumlah di atas setiap batang.
    """
    fig, ax = plt.subplots(figsize=(14, 7))
    df_sorted = df.sort_values(by="Jumlah Pasien", ascending=False).reset_index(drop=True)

    bars = ax.bar(df_sorted["Provinsi"].astype(str), df_sorted["Jumlah Pasien"])

    ax.set_title("Distribusi Pasien per Provinsi", fontsize=16)
    ax.set_xlabel("Provinsi", fontsize=12)
    ax.set_ylabel("Jumlah Pasien", fontsize=12)

    ax.tick_params(axis='x', labelrotation=45)
    for lbl in ax.get_xticklabels():
        lbl.set_ha('right')

    try:
        ax.bar_label(bars, labels=[str(int(v)) for v in df_sorted["Jumlah Pasien"]], padding=3)
    except Exception:
        for rect, val in zip(bars, df_sorted["Jumlah Pasien"]):
            ax.annotate(
                f"{int(val)}",
                xy=(rect.get_x() + rect.get_width() / 2, rect.get_height()),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center", va="bottom"
            )

    fig.tight_layout()
    return fig

# =========================
# SIDEBAR OPSI
# =========================
st.sidebar.header("⚙️ Opsi Tampilan")
min_count = st.sidebar.number_input("Filter minimum jumlah pasien", min_value=0, value=0, step=1)
chart_top_n = st.sidebar.slider("Jumlah provinsi pada grafik batang", min_value=5, max_value=40, value=20, step=1)

# =========================
# PROSES DATA UTAMA
# =========================
df_prov = load_rekap_provinsi()
if df_prov.empty:
    st.warning("Data pasien tidak ditemukan di database.")
    st.stop()

# Filter minimum jumlah pasien (default 0 = tampilkan semua agar total = 3640)
df_filtered = df_prov.copy()
if min_count > 0:
    df_filtered = df_filtered[df_filtered["Jumlah Pasien"] >= min_count].copy()

total_pasien_real = int(df_filtered["Jumlah Pasien"].sum())
total_persentase = round(float(df_filtered["Persentase"].sum()), 2)

# =========================
# TAMPILAN: TABEL
# =========================
st.subheader(f"📋 Rekap Per Provinsi (Total Pasien: {total_pasien_real})")

df_to_show = df_filtered[["Provinsi", "Jumlah Pasien", "Persentase"]].sort_values(
    by=["Jumlah Pasien", "Provinsi"], ascending=[False, True]
).copy()

# Tambahkan kolom nomor urut (1..N)
df_to_show.insert(0, "No", range(1, len(df_to_show) + 1))

# Tambahkan baris TOTAL di bagian paling bawah tabel
row_total = pd.DataFrame([{
    "No": None,
    "Provinsi": "TOTAL",
    "Jumlah Pasien": total_pasien_real,
    "Persentase": 100.00 if min_count == 0 else total_persentase
}])
df_to_show = pd.concat([df_to_show, row_total], ignore_index=True)
df_to_show["No"] = df_to_show["No"].astype("Int64")

st.dataframe(
    df_to_show.style.format({"Persentase": "{:.2f}%"}),
    use_container_width=True,
    hide_index=True
)

# =========================
# DOWNLOAD EXCEL
# =========================
if not df_to_show.empty:
    buffer = io.BytesIO()
    with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
        df_to_show.to_excel(writer, index=False, sheet_name="Rekap Provinsi")
    buffer.seek(0)

    st.download_button(
        label="📥 Download Rekap Provinsi (Excel)",
        data=buffer,
        file_name="rekap_pasien_per_provinsi_lengkap.xlsx",
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )

# =========================
# TAMPILAN: GRAFIK BATANG
# =========================
st.subheader("📊 Grafik Persebaran per Provinsi")
df_chart = df_filtered.head(chart_top_n)
st.pyplot(plot_bar_with_labels(df_chart))

st.markdown("---")
st.caption("Sumber: Database PWH (Tabel `pwh.patients`, kolom `province`). Nilai kosong dipetakan ke **'Tanpa Provinsi'**.")
