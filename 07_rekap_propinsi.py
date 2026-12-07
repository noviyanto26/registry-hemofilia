# 07_rekap_propinsi.py
import os
import io
import pandas as pd
import streamlit as st
import pydeck as pdk
from typing import Callable, Optional
from sqlalchemy import create_engine, text
import matplotlib.pyplot as plt

# =========================
# KONFIGURASI HALAMAN
# =========================
st.set_page_config(
    page_title="Rekapitulasi & Peta Pasien per Provinsi",
    page_icon="🗺️",
    layout="wide"
)
st.title("🗺️ Rekapitulasi & Peta Persebaran Pasien per Provinsi")
st.markdown(
    "Halaman ini menampilkan **rekapitulasi dan peta persebaran jumlah pasien per provinsi** "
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
# UTIL GEOCODING
# =========================
def load_propinsi_geo_from_db() -> pd.DataFrame:
    """Mengambil referensi koordinat dari tabel public.kota_geo_new"""
    try:
        q = "SELECT propinsi, lat, lon FROM public.kota_geo_new;"
        df_geo = run_query(q)
        if "propinsi" in df_geo.columns:
            df_geo["propinsi"] = df_geo["propinsi"].astype(str).str.strip()
        return df_geo
    except Exception:
        return pd.DataFrame(columns=["propinsi", "lat", "lon"])

def lookup_coord_propinsi(prov_name: str, df_ref: pd.DataFrame) -> Optional[tuple]:
    """
    Mencari lat/lon berdasarkan nama provinsi (case-insensitive)
    serta menangani variasi nama umum (mis. DKI Jakarta vs Daerah Khusus Ibukota Jakarta).
    """
    if not prov_name:
        return None

    p = prov_name.strip().lower()
    aliases = {
        "daerah khusus ibukota jakarta": ["daerah khusus ibukota jakarta", "dki jakarta", "jakarta"],
        "dki jakarta": ["dki jakarta", "daerah khusus ibukota jakarta", "jakarta"],
        "daerah istimewa yogyakarta": ["daerah istimewa yogyakarta", "di yogyakarta", "diy", "yogyakarta"],
        "di yogyakarta": ["di yogyakarta", "daerah istimewa yogyakarta", "diy", "yogyakarta"],
        "kepulauan bangka belitung": ["kepulauan bangka belitung", "bangka belitung"],
        "kepulauan riau": ["kepulauan riau", "kepri"],
    }
    candidates = aliases.get(p, [p])

    if not df_ref.empty:
        df_norm = df_ref.copy()
        df_norm["propinsi_norm"] = df_norm["propinsi"].str.lower()

        for cand in candidates:
            hit = df_norm[df_norm["propinsi_norm"] == cand]
            if not hit.empty:
                r = hit.iloc[0]
                return float(r["lat"]), float(r["lon"])

    return None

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
st.sidebar.header("⚙️ Opsi Tampilan & Peta")
heatmap_radius = st.sidebar.slider("Radius Heatmap", min_value=10, max_value=100, value=50, step=5)
min_count = st.sidebar.number_input("Filter minimum jumlah pasien", min_value=0, value=0, step=1)
chart_top_n = st.sidebar.slider("Jumlah provinsi pada grafik batang", min_value=5, max_value=40, value=20, step=1)

# =========================
# PROSES DATA UTAMA
# =========================
df_prov = load_rekap_provinsi()
if df_prov.empty:
    st.warning("Data pasien tidak ditemukan di database.")
    st.stop()

# 1. Filter minimum jumlah pasien (default 0 = tampilkan semua agar total tetap utuh)
grouped = df_prov.copy()
if min_count > 0:
    grouped = grouped[grouped["Jumlah Pasien"] >= min_count].copy()

# 2. Load Referensi Geografis
geo_ref = load_propinsi_geo_from_db()

# 3. Lookup Koordinat untuk semua provinsi
grouped["coord"] = grouped["Provinsi"].apply(lambda p: lookup_coord_propinsi(p, geo_ref))

# 4. Pisahkan Lat/Lon
latlon = grouped["coord"].apply(pd.Series)
if latlon.shape[1] >= 2:
    latlon = latlon.iloc[:, :2]
    latlon.columns = ["lat", "lon"]
    grouped = pd.concat([grouped.drop(columns=["coord"]), latlon], axis=1)
else:
    grouped["lat"] = None
    grouped["lon"] = None

# =========================
# PEMISAHAN DATA: TABEL vs PETA
# =========================
# A. Data Tabel: Semua provinsi (termasuk yang lat/lon-nya None)
df_table = grouped.copy()

# B. Data Peta: Hanya provinsi yang memiliki lat/lon valid
valid_mask = (pd.notna(grouped["lat"])) & (pd.notna(grouped["lon"]))
grouped_valid_for_map = grouped[valid_mask].copy()

if not grouped_valid_for_map.empty:
    grouped_valid_for_map["radius"] = 8000
    grouped_valid_for_map["label"] = grouped_valid_for_map.apply(
        lambda r: f"{r['Provinsi']} : {int(r['Jumlah Pasien'])}", axis=1
    )

# =========================
# TAMPILAN: TABEL
# =========================
total_pasien_real = int(df_table["Jumlah Pasien"].sum())
total_persentase = round(float(df_table["Persentase"].sum()), 2)

st.subheader(f"📋 Rekap Per Provinsi (Total Pasien: {total_pasien_real})")

display_cols = ["Provinsi", "Jumlah Pasien", "Persentase", "lat", "lon"]
df_to_show = df_table[display_cols].sort_values(
    by=["Jumlah Pasien", "Provinsi"], ascending=[False, True]
).copy()

# Tambahkan kolom nomor urut (1..N)
df_to_show.insert(0, "No", range(1, len(df_to_show) + 1))

# Tambahkan baris TOTAL di bagian paling bawah tabel
row_total = pd.DataFrame([{
    "No": None,
    "Provinsi": "TOTAL",
    "Jumlah Pasien": total_pasien_real,
    "Persentase": 100.00 if min_count == 0 else total_persentase,
    "lat": None,
    "lon": None
}])
df_to_show = pd.concat([df_to_show, row_total], ignore_index=True)
df_to_show["No"] = df_to_show["No"].astype("Int64")

st.dataframe(
    df_to_show.style.format({"Persentase": "{:.2f}%"}, na_rep="None"),
    use_container_width=True,
    hide_index=True
)

# Info jika ada provinsi tanpa koordinat
count_no_geo = len(df_table) - len(grouped_valid_for_map)
if count_no_geo > 0:
    st.info(
        f"ℹ️ Ada **{count_no_geo} area/provinsi** yang koordinatnya kosong "
        "(lihat kolom `lat`/`lon` bernilai `None` di tabel atas). Data ini tetap dihitung dalam total, namun tidak muncul di Peta."
    )

# =========================
# TAMPILAN: PETA
# =========================
st.subheader("🗺️ Peta Persebaran Pasien per Provinsi")

if grouped_valid_for_map.empty:
    st.warning("Tidak ada data provinsi yang memiliki koordinat valid untuk ditampilkan di peta.")
else:
    def_view = pdk.ViewState(latitude=-2.5, longitude=118.0, zoom=4.5, pitch=0)

    heatmap_layer = pdk.Layer(
        "HeatmapLayer",
        data=grouped_valid_for_map,
        get_position='[lon, lat]',
        get_weight="Jumlah Pasien",
        radius_pixels=int(heatmap_radius)
    )

    scatter_layer = pdk.Layer(
        "ScatterplotLayer",
        data=grouped_valid_for_map,
        get_position='[lon, lat]',
        get_radius='radius',
        get_fill_color='[200, 30, 0, 160]',
        pickable=True,
        auto_highlight=True,
        radius_min_pixels=3,
        radius_max_pixels=10
    )

    text_layer = pdk.Layer(
        "TextLayer",
        data=grouped_valid_for_map,
        get_position='[lon, lat]',
        get_text="label",
        get_size=14,
        get_color=[0, 0, 0],
        get_angle=0,
        billboard=True,
        get_alignment_baseline="'bottom'"
    )

    tooltip = {
        "html": "<b>Provinsi: {Provinsi}</b><br/>Jumlah Pasien: {Jumlah Pasien} ({Persentase}%)",
        "style": {"backgroundColor": "white", "color": "black", "zIndex": "999"}
    }

    def get_map_style():
        token = st.secrets.get("MAPBOX_TOKEN", os.getenv("MAPBOX_TOKEN"))
        return "mapbox://styles/mapbox/light-v9" if token else None

    st.pydeck_chart(pdk.Deck(
        map_style=get_map_style(),
        initial_view_state=def_view,
        layers=[heatmap_layer, scatter_layer, text_layer],
        tooltip=tooltip
    ))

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
df_chart = df_filtered = df_table.head(chart_top_n)
st.pyplot(plot_bar_with_labels(df_chart))

st.markdown("---")
st.caption(
    "Sumber: Database PWH (Tabel `pwh.patients`, kolom `province`). "
    "Koordinat peta berdasarkan referensi tabel `public.kota_geo_new`."
)
