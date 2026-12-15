import datetime
import io
import os
from typing import Dict, Optional, Tuple

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pandas import ExcelWriter
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
import streamlit as st

# ==============================================================================
# KONFIGURASI HALAMAN STREAMLIT
# ==============================================================================
st.set_page_config(
    page_title="Simulasi Kebutuhan Obat Faktor Pembekuan Darah Hemofilia",
    page_icon="💉",
    layout="wide",
)

st.title("💉 SIMULASI KEBUTUHAN OBAT FAKTOR PEMBEKUAN DARAH HEMOFILIA")
st.markdown(
    "**Estimasi Kebutuhan Faktor VIII (FVIII) dan Faktor IX (FIX) Berdasarkan Jumlah Pasien dan Kelompok Usia.**"
)


# ==============================================================================
# HELPER FORMAT ANGKA INDONESIA (PEMISAH RIBUAN TITIK, TANPA DESIMAL DI TABEL)
# ==============================================================================
def fmt_ribuan_bulat(val) -> str:
    """Memformat angka bulat dengan tanda pemisah ribuan titik (.)."""
    if pd.isna(val) or val is None:
        return "-"
    return f"{round(float(val)):,}".replace(",", ".")


def fmt_iu_bulat(val: float) -> str:
    """Memformat kebutuhan IU menjadi angka bulat dengan pemisah ribuan titik (.)."""
    return f"{fmt_ribuan_bulat(val)} IU"


def fmt_param(val: float) -> str:
    """Memformat parameter input (dosis/BB) dengan titik sebagai pemisah ribuan."""
    if float(val).is_integer():
        return f"{int(val):,}".replace(",", ".")
    s = f"{float(val):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return s


# ==============================================================================
# KONEKSI DATABASE (SESUAI REFERENSI 02_rekap_pwh)
# ==============================================================================
def _resolve_db_url() -> Optional[str]:
    """Mencari DATABASE_URL dari st.secrets atau environment variables."""
    try:
        sec = st.secrets.get("DATABASE_URL", "")
        if sec:
            return sec
    except Exception:
        pass
    env = os.environ.get("DATABASE_URL")
    if env:
        return env

    st.error(
        "DATABASE_URL tidak ditemukan. Mohon atur di `.streamlit/secrets.toml`"
        " atau sebagai environment variable."
    )
    st.code('DATABASE_URL = "postgresql://USER:PASSWORD@HOST:PORT/DATABASE"')
    return None


@st.cache_resource(show_spinner="Menghubungkan ke database...")
def get_engine(dsn: str) -> Engine:
    """Membuat dan menyimpan koneksi database engine."""
    if not dsn:
        st.stop()
    try:
        engine = create_engine(dsn, pool_pre_ping=True)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return engine
    except Exception as e:
        st.error(f"Gagal terhubung ke database: {e}")
        st.stop()


@st.cache_data(ttl=300, show_spinner="Mengambil data pasien terbaru dari database...")
def fetch_patient_data(_engine: Engine) -> pd.DataFrame:
    """
    Mengambil data pasien unik dari pwh.patients, pwh.patients_with_age,
    dan pwh.hemo_diagnoses menggunakan DISTINCT ON (p.id) agar setiap pasien
    hanya dihitung satu kali.
    """
    query = text("""
        SELECT DISTINCT ON (p.id)
            p.id,
            p.full_name,
            v.usia_tahun AS usia,
            COALESCE(NULLIF(TRIM(p.cabang), ''), 'Tanpa Cabang') AS cabang,
            d.hemo_type,
            d.severity
        FROM pwh.patients p
        LEFT JOIN pwh.patients_with_age v ON p.id = v.id
        LEFT JOIN pwh.hemo_diagnoses d ON p.id = d.patient_id
        ORDER BY p.id, d.id DESC NULLS LAST;
    """)
    try:
        with _engine.connect() as connection:
            df = pd.read_sql(query, connection)
        return df
    except Exception as e:
        st.error(f"Gagal mengambil data dari database: {e}")
        st.info(
            "Pastikan schema 'pwh' beserta tabel 'patients', 'patients_with_age', "
            "dan 'hemo_diagnoses' tersedia dan memiliki hak akses baca."
        )
        return pd.DataFrame()


# ==============================================================================
# PENGOLAHAN & VALIDASI DATA PASIEN
# ==============================================================================
def standardize_hemo_type(raw_type) -> str:
    """Menstandarkan nilai hemo_type menjadi 'Hemofilia A', 'Hemofilia B', atau 'Lainnya'."""
    if pd.isna(raw_type):
        return "Lainnya"
    val = str(raw_type).strip().lower()
    if val in ("a", "hemofilia a", "hemophilia a"):
        return "Hemofilia A"
    if val in ("b", "hemofilia b", "hemophilia b"):
        return "Hemofilia B"
    return "Lainnya"


def classify_age_category(age) -> str:
    """
    Mengelompokkan usia pasien:
    - Usia < 18 tahun -> 'Anak'
    - Usia >= 18 tahun -> 'Dewasa'
    - Usia kosong/tidak valid -> 'Tanpa Data Usia'
    """
    if pd.isna(age):
        return "Tanpa Data Usia"
    try:
        age_val = float(age)
    except (ValueError, TypeError):
        return "Tanpa Data Usia"

    if age_val < 0:
        return "Tanpa Data Usia"
    if age_val < 18:
        return "Anak"
    return "Dewasa"


def prepare_patient_counts(df: pd.DataFrame, selected_cabang: str) -> Dict[str, int]:
    """
    Menghitung jumlah pasien unik berdasarkan filter cabang, jenis hemofilia,
    dan kelompok usia. Pasien tanpa data usia tidak dimasukkan ke dalam perhitungan.
    """
    if df.empty:
        return {
            "ha_anak": 0,
            "ha_dewasa": 0,
            "hb_anak": 0,
            "hb_dewasa": 0,
            "ha_tanpa_usia": 0,
            "hb_tanpa_usia": 0,
            "total_valid": 0,
            "total_excluded_no_age": 0,
        }

    # Pastikan ID pasien unik (pencegahan ganda)
    work_df = df.drop_duplicates(subset=["id"]).copy()

    if selected_cabang != "Semua Cabang" and "cabang" in work_df.columns:
        work_df = work_df[work_df["cabang"] == selected_cabang].copy()

    work_df["jenis_hemofilia"] = work_df["hemo_type"].apply(standardize_hemo_type)
    work_df["kategori_usia"] = work_df["usia"].apply(classify_age_category)

    ha_anak = int(
        (
            (work_df["jenis_hemofilia"] == "Hemofilia A")
            & (work_df["kategori_usia"] == "Anak")
        ).sum()
    )
    ha_dewasa = int(
        (
            (work_df["jenis_hemofilia"] == "Hemofilia A")
            & (work_df["kategori_usia"] == "Dewasa")
        ).sum()
    )
    hb_anak = int(
        (
            (work_df["jenis_hemofilia"] == "Hemofilia B")
            & (work_df["kategori_usia"] == "Anak")
        ).sum()
    )
    hb_dewasa = int(
        (
            (work_df["jenis_hemofilia"] == "Hemofilia B")
            & (work_df["kategori_usia"] == "Dewasa")
        ).sum()
    )

    ha_tanpa_usia = int(
        (
            (work_df["jenis_hemofilia"] == "Hemofilia A")
            & (work_df["kategori_usia"] == "Tanpa Data Usia")
        ).sum()
    )
    hb_tanpa_usia = int(
        (
            (work_df["jenis_hemofilia"] == "Hemofilia B")
            & (work_df["kategori_usia"] == "Tanpa Data Usia")
        ).sum()
    )

    return {
        "ha_anak": ha_anak,
        "ha_dewasa": ha_dewasa,
        "hb_anak": hb_anak,
        "hb_dewasa": hb_dewasa,
        "ha_tanpa_usia": ha_tanpa_usia,
        "hb_tanpa_usia": hb_tanpa_usia,
        "total_valid": ha_anak + ha_dewasa + hb_anak + hb_dewasa,
        "total_excluded_no_age": ha_tanpa_usia + hb_tanpa_usia,
    }


# ==============================================================================
# FORMULA PERHITUNGAN KEBUTUHAN OBAT (ASUMSI 1X PEMBERIAN/MINGGU)
# ==============================================================================
def validate_parameters(
    dosis_anak: Optional[float],
    dosis_dewasa: Optional[float],
    bb_anak: Optional[float],
    bb_dewasa: Optional[float],
) -> Tuple[bool, str]:
    """Memvalidasi parameter input simulasi anak & dewasa agar lengkap dan tidak negatif."""
    if (
        dosis_anak is None
        or dosis_dewasa is None
        or bb_anak is None
        or bb_dewasa is None
    ):
        return (
            False,
            "Parameter simulasi belum lengkap. Mohon isi nilai dosis (anak & dewasa) dan rata-rata berat badan.",
        )
    if dosis_anak < 0 or dosis_dewasa < 0 or bb_anak < 0 or bb_dewasa < 0:
        return False, "Nilai dosis dan berat badan tidak boleh negatif."
    if (dosis_anak == 0 and dosis_dewasa == 0) or (bb_anak == 0 and bb_dewasa == 0):
        return (
            False,
            "Nilai dosis dan berat badan harus lebih besar dari 0 untuk menghasilkan simulasi.",
        )
    return True, "Valid"


def calculate_factor_needs(
    jml_anak: int,
    jml_dewasa: int,
    dosis_anak_iu_per_kg: Optional[float],
    dosis_dewasa_iu_per_kg: Optional[float],
    bb_anak_kg: Optional[float],
    bb_dewasa_kg: Optional[float],
) -> Optional[Dict[str, float]]:
    """
    Menghitung kebutuhan obat konsentrat faktor (FVIII atau FIX) dengan presisi penuh:
    - Mingguan Anak   = Jumlah pasien anak * Dosis anak * BB rata-rata anak
    - Mingguan Dewasa = Jumlah pasien dewasa * Dosis dewasa * BB rata-rata dewasa
    - Bulanan         = Mingguan * 4 minggu
    - Tahunan         = Mingguan * 52 minggu
    Asumsi pemberian: 1 kali per minggu.
    """
    is_valid, _ = validate_parameters(
        dosis_anak_iu_per_kg, dosis_dewasa_iu_per_kg, bb_anak_kg, bb_dewasa_kg
    )
    if not is_valid:
        return None

    # Jika jumlah pasien 0, hasil kebutuhan wajib 0.0
    mingguan_anak = (
        float(jml_anak) * float(dosis_anak_iu_per_kg) * float(bb_anak_kg)
        if jml_anak > 0
        else 0.0
    )
    mingguan_dewasa = (
        float(jml_dewasa) * float(dosis_dewasa_iu_per_kg) * float(bb_dewasa_kg)
        if jml_dewasa > 0
        else 0.0
    )

    bulanan_anak = mingguan_anak * 4.0
    bulanan_dewasa = mingguan_dewasa * 4.0

    tahunan_anak = mingguan_anak * 52.0
    tahunan_dewasa = mingguan_dewasa * 52.0

    return {
        "jml_anak": int(jml_anak),
        "jml_dewasa": int(jml_dewasa),
        "dosis_anak": float(dosis_anak_iu_per_kg),
        "dosis_dewasa": float(dosis_dewasa_iu_per_kg),
        "bb_anak": float(bb_anak_kg),
        "bb_dewasa": float(bb_dewasa_kg),
        "mingguan_anak": mingguan_anak,
        "mingguan_dewasa": mingguan_dewasa,
        "mingguan_total": mingguan_anak + mingguan_dewasa,
        "bulanan_anak": bulanan_anak,
        "bulanan_dewasa": bulanan_dewasa,
        "bulanan_total": bulanan_anak + bulanan_dewasa,
        "tahunan_anak": tahunan_anak,
        "tahunan_dewasa": tahunan_dewasa,
        "tahunan_total": tahunan_anak + tahunan_dewasa,
    }


def build_recap_dataframe(
    res_a: Optional[Dict[str, float]], res_b: Optional[Dict[str, float]]
) -> pd.DataFrame:
    """
    Membuat DataFrame Rekapitulasi dengan struktur sesuai spesifikasi
    serta memisahkan Total FVIII dan Total FIX agar kedua obat tidak tercampur.
    """
    rows = []

    if res_a is not None:
        rows.append(
            {
                "Jenis Hemofilia": "Hemofilia A (FVIII)",
                "Kelompok Pasien": "Anak",
                "Jumlah Pasien": res_a["jml_anak"],
                "Dosis IU/kgBB": res_a["dosis_anak"],
                "BB Rata-rata (kg)": res_a["bb_anak"],
                "Kebutuhan Mingguan (IU)": res_a["mingguan_anak"],
                "Kebutuhan Bulanan (IU)": res_a["bulanan_anak"],
                "Kebutuhan Tahunan (IU)": res_a["tahunan_anak"],
            }
        )
        rows.append(
            {
                "Jenis Hemofilia": "Hemofilia A (FVIII)",
                "Kelompok Pasien": "Dewasa",
                "Jumlah Pasien": res_a["jml_dewasa"],
                "Dosis IU/kgBB": res_a["dosis_dewasa"],
                "BB Rata-rata (kg)": res_a["bb_dewasa"],
                "Kebutuhan Mingguan (IU)": res_a["mingguan_dewasa"],
                "Kebutuhan Bulanan (IU)": res_a["bulanan_dewasa"],
                "Kebutuhan Tahunan (IU)": res_a["tahunan_dewasa"],
            }
        )
        rows.append(
            {
                "Jenis Hemofilia": "TOTAL KEBUTUHAN FVIII (Hemofilia A)",
                "Kelompok Pasien": "Semua Usia",
                "Jumlah Pasien": res_a["jml_anak"] + res_a["jml_dewasa"],
                "Dosis IU/kgBB": None,
                "BB Rata-rata (kg)": None,
                "Kebutuhan Mingguan (IU)": res_a["mingguan_total"],
                "Kebutuhan Bulanan (IU)": res_a["bulanan_total"],
                "Kebutuhan Tahunan (IU)": res_a["tahunan_total"],
            }
        )

    if res_b is not None:
        rows.append(
            {
                "Jenis Hemofilia": "Hemofilia B (FIX)",
                "Kelompok Pasien": "Anak",
                "Jumlah Pasien": res_b["jml_anak"],
                "Dosis IU/kgBB": res_b["dosis_anak"],
                "BB Rata-rata (kg)": res_b["bb_anak"],
                "Kebutuhan Mingguan (IU)": res_b["mingguan_anak"],
                "Kebutuhan Bulanan (IU)": res_b["bulanan_anak"],
                "Kebutuhan Tahunan (IU)": res_b["tahunan_anak"],
            }
        )
        rows.append(
            {
                "Jenis Hemofilia": "Hemofilia B (FIX)",
                "Kelompok Pasien": "Dewasa",
                "Jumlah Pasien": res_b["jml_dewasa"],
                "Dosis IU/kgBB": res_b["dosis_dewasa"],
                "BB Rata-rata (kg)": res_b["bb_dewasa"],
                "Kebutuhan Mingguan (IU)": res_b["mingguan_dewasa"],
                "Kebutuhan Bulanan (IU)": res_b["bulanan_dewasa"],
                "Kebutuhan Tahunan (IU)": res_b["tahunan_dewasa"],
            }
        )
        rows.append(
            {
                "Jenis Hemofilia": "TOTAL KEBUTUHAN FIX (Hemofilia B)",
                "Kelompok Pasien": "Semua Usia",
                "Jumlah Pasien": res_b["jml_anak"] + res_b["jml_dewasa"],
                "Dosis IU/kgBB": None,
                "BB Rata-rata (kg)": None,
                "Kebutuhan Mingguan (IU)": res_b["mingguan_total"],
                "Kebutuhan Bulanan (IU)": res_b["bulanan_total"],
                "Kebutuhan Tahunan (IU)": res_b["tahunan_total"],
            }
        )

    return pd.DataFrame(rows)


# ==============================================================================
# VISUALISASI GRAFIK (MATPLOTLIB)
# ==============================================================================
def _annotate_bars(ax):
    """Menambahkan label nilai IU bulat dengan pemisah titik pada setiap batang grafik."""
    for container in ax.containers:
        labels = [
            fmt_ribuan_bulat(v) if v > 0 else "0"
            for v in container.datavalues
        ]
        ax.bar_label(container, labels=labels, padding=3, fontsize=9, fontweight="bold")


def plot_single_factor_chart(
    res: Dict[str, float], factor_name: str, color_palette: Tuple[str, str]
) -> plt.Figure:
    """
    Grafik kebutuhan bulanan dan tahunan (Anak vs Dewasa) untuk satu jenis faktor (FVIII atau FIX).
    """
    categories = ["Pasien Anak (< 18 thn)", "Pasien Dewasa (>= 18 thn)"]
    bulanan = [res["bulanan_anak"], res["bulanan_dewasa"]]
    tahunan = [res["tahunan_anak"], res["tahunan_dewasa"]]

    x = np.arange(len(categories))
    width = 0.35

    fig, ax = plt.subplots(figsize=(9, 5))
    ax.bar(
        x - width / 2,
        bulanan,
        width,
        label="Kebutuhan Bulanan (4 Minggu)",
        color=color_palette[0],
    )
    ax.bar(
        x + width / 2,
        tahunan,
        width,
        label="Kebutuhan Tahunan (52 Minggu)",
        color=color_palette[1],
    )

    ax.set_title(
        f"Estimasi Kebutuhan {factor_name} Bulanan & Tahunan Berdasarkan Kelompok Usia (Asumsi 1x/Minggu)",
        fontsize=11.5,
        fontweight="bold",
        pad=14,
    )
    ax.set_ylabel("Kebutuhan Obat (IU)", fontsize=10)
    ax.set_xticks(x)
    ax.set_xticklabels(categories, fontsize=10)
    ax.yaxis.set_major_formatter(
        plt.FuncFormatter(lambda val, pos: fmt_ribuan_bulat(val))
    )
    ax.grid(axis="y", linestyle="--", alpha=0.5)
    ax.legend(frameon=True)

    max_val = max(bulanan + tahunan) if (bulanan + tahunan) else 0
    ax.set_ylim(0, max_val * 1.18 if max_val > 0 else 10)

    _annotate_bars(ax)
    plt.tight_layout()
    return fig


def plot_comparison_chart(
    res_a: Optional[Dict[str, float]], res_b: Optional[Dict[str, float]]
) -> plt.Figure:
    """Grafik perbandingan total kebutuhan FVIII dan FIX (Bulanan & Tahunan)."""
    periods = ["Kebutuhan Bulanan (4 Minggu)", "Kebutuhan Tahunan (52 Minggu)"]
    fviii_vals = [
        res_a["bulanan_total"] if res_a else 0.0,
        res_a["tahunan_total"] if res_a else 0.0,
    ]
    fix_vals = [
        res_b["bulanan_total"] if res_b else 0.0,
        res_b["tahunan_total"] if res_b else 0.0,
    ]

    x = np.arange(len(periods))
    width = 0.35

    fig, ax = plt.subplots(figsize=(10, 5.5))
    ax.bar(
        x - width / 2,
        fviii_vals,
        width,
        label="Faktor VIII (Hemofilia A)",
        color="#1F4E78",
    )
    ax.bar(
        x + width / 2,
        fix_vals,
        width,
        label="Faktor IX (Hemofilia B)",
        color="#2E8B57",
    )

    ax.set_title(
        "Perbandingan Total Estimasi Kebutuhan Faktor VIII (FVIII) vs Faktor IX (FIX) — Asumsi 1x/Minggu",
        fontsize=12,
        fontweight="bold",
        pad=15,
    )
    ax.set_ylabel("Total Kebutuhan Obat (IU)", fontsize=11)
    ax.set_xticks(x)
    ax.set_xticklabels(periods, fontsize=11)
    ax.yaxis.set_major_formatter(
        plt.FuncFormatter(lambda val, pos: fmt_ribuan_bulat(val))
    )
    ax.grid(axis="y", linestyle="--", alpha=0.5)
    ax.legend(frameon=True)

    max_val = max(fviii_vals + fix_vals) if (fviii_vals + fix_vals) else 0
    ax.set_ylim(0, max_val * 1.18 if max_val > 0 else 10)

    _annotate_bars(ax)
    plt.tight_layout()
    return fig


# ==============================================================================
# EKSPOR EXCEL (.XLSX) PROFESIONAL
# ==============================================================================
def generate_excel_report(
    res_a: Optional[Dict[str, float]],
    res_b: Optional[Dict[str, float]],
    counts: Dict[str, int],
    selected_cabang: str,
    sim_timestamp: str,
) -> bytes:
    """
    Menghasilkan file Excel (.xlsx) dengan 4 sheet wajib:
    1. Ringkasan Simulasi
    2. Rincian Hemofilia A
    3. Rincian Hemofilia B
    4. Parameter Simulasi
    """
    output = io.BytesIO()

    with ExcelWriter(output, engine="xlsxwriter") as writer:
        wb = writer.book

        title_fmt = wb.add_format(
            {"bold": True, "font_size": 14, "font_name": "Arial", "font_color": "#1F4E78"}
        )
        meta_fmt = wb.add_format(
            {"bold": True, "font_size": 10, "font_name": "Arial", "font_color": "#333333"}
        )
        note_fmt = wb.add_format(
            {"italic": True, "font_size": 9, "font_name": "Arial", "font_color": "#555555"}
        )
        header_fmt = wb.add_format(
            {
                "bold": True,
                "font_name": "Arial",
                "font_size": 10,
                "font_color": "#FFFFFF",
                "bg_color": "#1F4E78",
                "border": 1,
                "align": "center",
                "valign": "vcenter",
                "text_wrap": True,
            }
        )
        text_fmt = wb.add_format(
            {"font_name": "Arial", "font_size": 10, "border": 1, "valign": "vcenter"}
        )
        int_fmt = wb.add_format(
            {
                "font_name": "Arial",
                "font_size": 10,
                "border": 1,
                "num_format": "#,##0",
                "align": "right",
                "valign": "vcenter",
            }
        )
        total_text_fmt = wb.add_format(
            {
                "bold": True,
                "font_name": "Arial",
                "font_size": 10,
                "bg_color": "#E8F4F8",
                "border": 1,
                "valign": "vcenter",
            }
        )
        total_int_fmt = wb.add_format(
            {
                "bold": True,
                "font_name": "Arial",
                "font_size": 10,
                "bg_color": "#E8F4F8",
                "border": 1,
                "num_format": "#,##0",
                "align": "right",
                "valign": "vcenter",
            }
        )

        def write_sheet_header(ws, sheet_title: str):
            ws.write(0, 0, sheet_title, title_fmt)
            ws.write(1, 0, f"Cabang Terpilih: {selected_cabang}", meta_fmt)
            ws.write(2, 0, f"Tanggal & Waktu Simulasi: {sim_timestamp}", meta_fmt)
            ws.write(
                3,
                0,
                "Catatan: Estimasi berdasarkan asumsi pemberian 1x/minggu (4 minggu/bulan, 52 minggu/tahun). Wajib divalidasi tenaga medis.",
                note_fmt,
            )

        def autofit_columns(ws, df_table: pd.DataFrame):
            for idx, col in enumerate(df_table.columns):
                series_len = (
                    df_table[col].fillna("").astype(str).map(len).max()
                    if not df_table.empty
                    else 0
                )
                width = min(max(series_len, len(str(col))) + 5, 45)
                ws.set_column(idx, idx, width)

        # ----------------------------------------------------------------------
        # SHEET 1: RINGKASAN SIMULASI
        # ----------------------------------------------------------------------
        ws1 = wb.add_worksheet("Ringkasan Simulasi")
        write_sheet_header(
            ws1, "RINGKASAN SIMULASI KEBUTUHAN OBAT FAKTOR VIII & FAKTOR IX"
        )

        df_recap = build_recap_dataframe(res_a, res_b)
        start_row = 5
        if not df_recap.empty:
            ws1.set_row(start_row, 26)
            for col_idx, col_name in enumerate(df_recap.columns):
                ws1.write(start_row, col_idx, col_name, header_fmt)

            for r_idx, row in df_recap.iterrows():
                excel_r = start_row + 1 + r_idx
                is_total = "TOTAL" in str(row["Jenis Hemofilia"]).upper()
                for c_idx, col_name in enumerate(df_recap.columns):
                    val = row[col_name]
                    if pd.isna(val):
                        ws1.write(
                            excel_r, c_idx, "-", total_text_fmt if is_total else text_fmt
                        )
                    elif col_name in (
                        "Jumlah Pasien",
                        "Dosis IU/kgBB",
                        "BB Rata-rata (kg)",
                        "Kebutuhan Mingguan (IU)",
                        "Kebutuhan Bulanan (IU)",
                        "Kebutuhan Tahunan (IU)",
                    ):
                        ws1.write_number(
                            excel_r,
                            c_idx,
                            round(float(val)),
                            total_int_fmt if is_total else int_fmt,
                        )
                    else:
                        ws1.write(
                            excel_r,
                            c_idx,
                            str(val),
                            total_text_fmt if is_total else text_fmt,
                        )
            autofit_columns(ws1, df_recap)

        # ----------------------------------------------------------------------
        # FUNGSI HELPER UNTUK SHEET 2 & 3 (RINCIAN HEMOFILIA A & B)
        # ----------------------------------------------------------------------
        def build_detail_sheet(
            ws, title: str, factor_label: str, res: Optional[Dict[str, float]]
        ):
            write_sheet_header(ws, title)
            if res is None:
                ws.write(
                    5,
                    0,
                    f"Simulasi {factor_label} belum dihitung karena parameter belum lengkap.",
                    meta_fmt,
                )
                ws.set_column(0, 0, 60)
                return

            detail_rows = [
                {
                    "Kelompok Pasien": "Pasien Anak (< 18 Tahun)",
                    "Jumlah Pasien": res["jml_anak"],
                    f"Dosis {factor_label} (IU/kgBB)": res["dosis_anak"],
                    "Rata-rata Berat Badan (kg)": res["bb_anak"],
                    f"Kebutuhan {factor_label} Mingguan (IU)": res["mingguan_anak"],
                    f"Kebutuhan {factor_label} Bulanan - 4 Minggu (IU)": res["bulanan_anak"],
                    f"Kebutuhan {factor_label} Tahunan - 52 Minggu (IU)": res["tahunan_anak"],
                },
                {
                    "Kelompok Pasien": "Pasien Dewasa (>= 18 Tahun)",
                    "Jumlah Pasien": res["jml_dewasa"],
                    f"Dosis {factor_label} (IU/kgBB)": res["dosis_dewasa"],
                    "Rata-rata Berat Badan (kg)": res["bb_dewasa"],
                    f"Kebutuhan {factor_label} Mingguan (IU)": res["mingguan_dewasa"],
                    f"Kebutuhan {factor_label} Bulanan - 4 Minggu (IU)": res["bulanan_dewasa"],
                    f"Kebutuhan {factor_label} Tahunan - 52 Minggu (IU)": res["tahunan_dewasa"],
                },
                {
                    "Kelompok Pasien": f"TOTAL KEBUTUHAN {factor_label}",
                    "Jumlah Pasien": res["jml_anak"] + res["jml_dewasa"],
                    f"Dosis {factor_label} (IU/kgBB)": None,
                    "Rata-rata Berat Badan (kg)": None,
                    f"Kebutuhan {factor_label} Mingguan (IU)": res["mingguan_total"],
                    f"Kebutuhan {factor_label} Bulanan - 4 Minggu (IU)": res["bulanan_total"],
                    f"Kebutuhan {factor_label} Tahunan - 52 Minggu (IU)": res["tahunan_total"],
                },
            ]
            df_detail = pd.DataFrame(detail_rows)
            s_row = 5
            ws.set_row(s_row, 28)
            for c_idx, c_name in enumerate(df_detail.columns):
                ws.write(s_row, c_idx, c_name, header_fmt)

            for r_idx, row in df_detail.iterrows():
                ex_r = s_row + 1 + r_idx
                is_tot = "TOTAL" in str(row["Kelompok Pasien"]).upper()
                for c_idx, c_name in enumerate(df_detail.columns):
                    val = row[c_name]
                    if pd.isna(val):
                        ws.write(
                            ex_r, c_idx, "-", total_text_fmt if is_tot else text_fmt
                        )
                    elif c_idx >= 1:
                        ws.write_number(
                            ex_r,
                            c_idx,
                            round(float(val)),
                            total_int_fmt if is_tot else int_fmt,
                        )
                    else:
                        ws.write(
                            ex_r, c_idx, str(val), total_text_fmt if is_tot else text_fmt
                        )
            autofit_columns(ws, df_detail)

        ws2 = wb.add_worksheet("Rincian Hemofilia A")
        build_detail_sheet(
            ws2, "RINCIAN ESTIMASI KEBUTUHAN FAKTOR VIII (HEMOFILIA A)", "FVIII", res_a
        )

        ws3 = wb.add_worksheet("Rincian Hemofilia B")
        build_detail_sheet(
            ws3, "RINCIAN ESTIMASI KEBUTUHAN FAKTOR IX (HEMOFILIA B)", "FIX", res_b
        )

        # ----------------------------------------------------------------------
        # SHEET 4: PARAMETER SIMULASI
        # ----------------------------------------------------------------------
        ws4 = wb.add_worksheet("Parameter Simulasi")
        write_sheet_header(ws4, "PARAMETER DAN ASUMSI SIMULASI")

        param_rows = [
            {"Kategori": "Filter Wilayah / Cabang", "Parameter": "Cabang Terpilih", "Nilai": selected_cabang, "Keterangan": "Sumber database schema pwh"},
            {"Kategori": "Data Pasien", "Parameter": "Pasien Anak Hemofilia A (< 18 thn)", "Nilai": counts["ha_anak"], "Keterangan": "ID unik dari database"},
            {"Kategori": "Data Pasien", "Parameter": "Pasien Dewasa Hemofilia A (>= 18 thn)", "Nilai": counts["ha_dewasa"], "Keterangan": "ID unik dari database"},
            {"Kategori": "Data Pasien", "Parameter": "Pasien Anak Hemofilia B (< 18 thn)", "Nilai": counts["hb_anak"], "Keterangan": "ID unik dari database"},
            {"Kategori": "Data Pasien", "Parameter": "Pasien Dewasa Hemofilia B (>= 18 thn)", "Nilai": counts["hb_dewasa"], "Keterangan": "ID unik dari database"},
            {"Kategori": "Data Pasien", "Parameter": "Pasien Tanpa Data Usia (Dikecualikan)", "Nilai": counts["total_excluded_no_age"], "Keterangan": "Tidak dihitung hingga data usia dilengkapi"},
            {"Kategori": "Input Hemofilia A", "Parameter": "Dosis Faktor VIII Anak (IU/kgBB)", "Nilai": res_a["dosis_anak"] if res_a else "Belum diisi", "Keterangan": "Input simulasi pengguna (Anak)"},
            {"Kategori": "Input Hemofilia A", "Parameter": "Dosis Faktor VIII Dewasa (IU/kgBB)", "Nilai": res_a["dosis_dewasa"] if res_a else "Belum diisi", "Keterangan": "Input simulasi pengguna (Dewasa)"},
            {"Kategori": "Input Hemofilia A", "Parameter": "Rata-rata Berat Badan Anak Hemofilia A (kg)", "Nilai": res_a["bb_anak"] if res_a else "Belum diisi", "Keterangan": "Input simulasi pengguna"},
            {"Kategori": "Input Hemofilia A", "Parameter": "Rata-rata Berat Badan Dewasa Hemofilia A (kg)", "Nilai": res_a["bb_dewasa"] if res_a else "Belum diisi", "Keterangan": "Input simulasi pengguna"},
            {"Kategori": "Input Hemofilia B", "Parameter": "Dosis Faktor IX Anak (IU/kgBB)", "Nilai": res_b["dosis_anak"] if res_b else "Belum diisi", "Keterangan": "Input simulasi pengguna (Anak)"},
            {"Kategori": "Input Hemofilia B", "Parameter": "Dosis Faktor IX Dewasa (IU/kgBB)", "Nilai": res_b["dosis_dewasa"] if res_b else "Belum diisi", "Keterangan": "Input simulasi pengguna (Dewasa)"},
            {"Kategori": "Input Hemofilia B", "Parameter": "Rata-rata Berat Badan Anak Hemofilia B (kg)", "Nilai": res_b["bb_anak"] if res_b else "Belum diisi", "Keterangan": "Input simulasi pengguna"},
            {"Kategori": "Input Hemofilia B", "Parameter": "Rata-rata Berat Badan Dewasa Hemofilia B (kg)", "Nilai": res_b["bb_dewasa"] if res_b else "Belum diisi", "Keterangan": "Input simulasi pengguna"},
            {"Kategori": "Asumsi Perhitungan", "Parameter": "Frekuensi Pemberian Dosis", "Nilai": "1 kali per minggu", "Keterangan": "Asumsi standar simulasi (bukan regimen klinis baku)"},
            {"Kategori": "Asumsi Perhitungan", "Parameter": "Konversi Minggu Bulanan & Tahunan", "Nilai": "4 minggu / 52 minggu", "Keterangan": "Bulanan = Mingguan x 4; Tahunan = Mingguan x 52"},
        ]
        df_params = pd.DataFrame(param_rows)
        p_row = 5
        ws4.set_row(p_row, 24)
        for c_idx, c_name in enumerate(df_params.columns):
            ws4.write(p_row, c_idx, c_name, header_fmt)

        for r_idx, row in df_params.iterrows():
            ex_r = p_row + 1 + r_idx
            for c_idx, c_name in enumerate(df_params.columns):
                val = row[c_name]
                if c_name == "Nilai" and isinstance(val, (int, float)):
                    ws4.write_number(ex_r, c_idx, round(float(val)), int_fmt)
                else:
                    ws4.write(ex_r, c_idx, str(val), text_fmt)
        autofit_columns(ws4, df_params)

    return output.getvalue()


# ==============================================================================
# INISIALISASI KONEKSI & DATA
# ==============================================================================
db_url = _resolve_db_url()
engine = get_engine(db_url)
raw_data_df = fetch_patient_data(engine)

if raw_data_df.empty:
    st.warning("Tidak ada data pasien yang dapat dimuat dari database.")
    st.stop()

# Filter Cabang di bagian atas agar berlaku global di semua tab
list_cabang = ["Semua Cabang"]
if "cabang" in raw_data_df.columns:
    list_cabang += sorted(raw_data_df["cabang"].dropna().astype(str).unique().tolist())

col_filter, col_info = st.columns([1.2, 2.8])
with col_filter:
    selected_cabang = st.selectbox("🏢 Pilih Cabang:", list_cabang)

counts = prepare_patient_counts(raw_data_df, selected_cabang)

with col_info:
    st.info(
        f"**Filter Aktif: {selected_cabang}** | Total Pasien Tervalidasi (Hemofilia A & B dengan data usia): "
        f"**{fmt_ribuan_bulat(counts['total_valid'])} pasien**. "
        + (
            f"*(Terdapat {fmt_ribuan_bulat(counts['total_excluded_no_age'])} pasien tanpa data usia yang dikecualikan dari simulasi hingga datanya dilengkapi).*"
            if counts["total_excluded_no_age"] > 0
            else ""
        )
    )

st.warning(
    "⚠️ **Catatan Penting Simulasi:** Nilai dosis (IU/kgBB) dan rata-rata berat badan (kg) merupakan **parameter simulasi** "
    "yang wajib ditetapkan dan divalidasi oleh tenaga medis. Perhitungan ini menggunakan **asumsi pemberian dosis 1 kali setiap minggu** "
    "(4 minggu untuk bulanan, 52 minggu untuk tahunan). Perubahan frekuensi pemberian akan mengubah kebutuhan obat secara proporsional. "
    "Hasil ini adalah estimasi perencanaan logistik, **bukan kebutuhan klinis aktual atau rekomendasi regimen terapi individual**."
)

# ==============================================================================
# FORM INPUT PARAMETER SIMULASI (TERPISAH ANAK & DEWASA UNTUK HEMOFILIA A & B)
# ==============================================================================
st.subheader("⚙️ Parameter Input Simulasi")
col_form_a, col_form_b = st.columns(2)

with col_form_a:
    with st.container(border=True):
        st.markdown("### 🅰️ Simulasi Hemofilia A (Faktor VIII / FVIII)")
        c_a1, c_a2 = st.columns(2)
        c_a1.number_input(
            "Jumlah Pasien Anak (< 18 thn)",
            value=counts["ha_anak"],
            disabled=True,
            key=f"disp_ha_anak_{selected_cabang}",
            help="Diambil otomatis dari database berdasarkan ID unik.",
        )
        c_a2.number_input(
            "Jumlah Pasien Dewasa (>= 18 thn)",
            value=counts["ha_dewasa"],
            disabled=True,
            key=f"disp_ha_dewasa_{selected_cabang}",
            help="Diambil otomatis dari database berdasarkan ID unik.",
        )

        c_a_d1, c_a_d2 = st.columns(2)
        dosis_fviii_anak = c_a_d1.number_input(
            "Dosis Faktor VIII Anak (IU/kgBB)",
            min_value=0.0,
            value=None,
            step=1.0,
            format="%.2f",
            placeholder="Dosis FVIII anak...",
            key="input_dosis_fviii_anak",
            help="Parameter simulasi dosis FVIII pasien anak yang ditetapkan oleh tenaga medis.",
        )
        dosis_fviii_dewasa = c_a_d2.number_input(
            "Dosis Faktor VIII Dewasa (IU/kgBB)",
            min_value=0.0,
            value=None,
            step=1.0,
            format="%.2f",
            placeholder="Dosis FVIII dewasa...",
            key="input_dosis_fviii_dewasa",
            help="Parameter simulasi dosis FVIII pasien dewasa yang ditetapkan oleh tenaga medis.",
        )

        c_a3, c_a4 = st.columns(2)
        bb_anak_ha = c_a3.number_input(
            "Rata-rata Berat Badan Anak (kg)",
            min_value=0.0,
            value=None,
            step=0.5,
            format="%.2f",
            placeholder="Contoh: 25",
            key="input_bb_anak_ha",
        )
        bb_dewasa_ha = c_a4.number_input(
            "Rata-rata Berat Badan Dewasa (kg)",
            min_value=0.0,
            value=None,
            step=0.5,
            format="%.2f",
            placeholder="Contoh: 60",
            key="input_bb_dewasa_ha",
        )

with col_form_b:
    with st.container(border=True):
        st.markdown("### 🅱️ Simulasi Hemofilia B (Faktor IX / FIX)")
        c_b1, c_b2 = st.columns(2)
        c_b1.number_input(
            "Jumlah Pasien Anak (< 18 thn)",
            value=counts["hb_anak"],
            disabled=True,
            key=f"disp_hb_anak_{selected_cabang}",
            help="Diambil otomatis dari database berdasarkan ID unik.",
        )
        c_b2.number_input(
            "Jumlah Pasien Dewasa (>= 18 thn)",
            value=counts["hb_dewasa"],
            disabled=True,
            key=f"disp_hb_dewasa_{selected_cabang}",
            help="Diambil otomatis dari database berdasarkan ID unik.",
        )

        c_b_d1, c_b_d2 = st.columns(2)
        dosis_fix_anak = c_b_d1.number_input(
            "Dosis Faktor IX Anak (IU/kgBB)",
            min_value=0.0,
            value=None,
            step=1.0,
            format="%.2f",
            placeholder="Dosis FIX anak...",
            key="input_dosis_fix_anak",
            help="Parameter simulasi dosis FIX pasien anak yang ditetapkan oleh tenaga medis.",
        )
        dosis_fix_dewasa = c_b_d2.number_input(
            "Dosis Faktor IX Dewasa (IU/kgBB)",
            min_value=0.0,
            value=None,
            step=1.0,
            format="%.2f",
            placeholder="Dosis FIX dewasa...",
            key="input_dosis_fix_dewasa",
            help="Parameter simulasi dosis FIX pasien dewasa yang ditetapkan oleh tenaga medis.",
        )

        c_b3, c_b4 = st.columns(2)
        bb_anak_hb = c_b3.number_input(
            "Rata-rata Berat Badan Anak (kg)",
            min_value=0.0,
            value=None,
            step=0.5,
            format="%.2f",
            placeholder="Contoh: 25",
            key="input_bb_anak_hb",
        )
        bb_dewasa_hb = c_b4.number_input(
            "Rata-rata Berat Badan Dewasa (kg)",
            min_value=0.0,
            value=None,
            step=0.5,
            format="%.2f",
            placeholder="Contoh: 60",
            key="input_bb_dewasa_hb",
        )

# Hitung hasil simulasi masing-masing secara independen
valid_a, msg_a = validate_parameters(
    dosis_fviii_anak, dosis_fviii_dewasa, bb_anak_ha, bb_dewasa_ha
)
valid_b, msg_b = validate_parameters(
    dosis_fix_anak, dosis_fix_dewasa, bb_anak_hb, bb_dewasa_hb
)

res_a = (
    calculate_factor_needs(
        counts["ha_anak"],
        counts["ha_dewasa"],
        dosis_fviii_anak,
        dosis_fviii_dewasa,
        bb_anak_ha,
        bb_dewasa_ha,
    )
    if valid_a
    else None
)
res_b = (
    calculate_factor_needs(
        counts["hb_anak"],
        counts["hb_dewasa"],
        dosis_fix_anak,
        dosis_fix_dewasa,
        bb_anak_hb,
        bb_dewasa_hb,
    )
    if valid_b
    else None
)

st.markdown("---")

# ==============================================================================
# NAVIGASI 5 TAB UTAMA
# ==============================================================================
tab1, tab2, tab3, tab4, tab5 = st.tabs(
    [
        "📊 1. Dashboard Simulasi",
        "🅰️ 2. Hemofilia A (Faktor VIII)",
        "🅱️ 3. Hemofilia B (Faktor IX)",
        "📋 4. Rekapitulasi Kebutuhan Obat",
        "📥 5. Unduh Laporan",
    ]
)


def render_factor_summary(
    res: Optional[Dict[str, float]], msg: str, factor_name: str, hemo_name: str
):
    """Komponen tampilan ringkasan hasil simulasi untuk Hemofilia A atau B."""
    if res is None:
        st.info(f"ℹ️ **Simulasi {hemo_name} ({factor_name}) belum aktif:** {msg}")
        return

    st.markdown(f"#### Ringkasan Parameter & Populasi — {hemo_name}")
    m1, m2, m3, m4, m5, m6 = st.columns(6)
    m1.metric("Pasien Anak", f"{fmt_ribuan_bulat(res['jml_anak'])} org")
    m2.metric("Pasien Dewasa", f"{fmt_ribuan_bulat(res['jml_dewasa'])} org")
    m3.metric(f"Dosis {factor_name} Anak", f"{fmt_param(res['dosis_anak'])} IU/kg")
    m4.metric(f"Dosis {factor_name} Dewasa", f"{fmt_param(res['dosis_dewasa'])} IU/kg")
    m5.metric("Rata-rata BB Anak", f"{fmt_param(res['bb_anak'])} kg")
    m6.metric("Rata-rata BB Dewasa", f"{fmt_param(res['bb_dewasa'])} kg")

    st.markdown(f"#### Estimasi Kebutuhan Obat {factor_name} (Asumsi 1x Pemberian/Minggu)")
    w1, w2, w3 = st.columns(3)
    w1.metric("Kebutuhan Mingguan Anak (1x/mgg)", fmt_iu_bulat(res["mingguan_anak"]))
    w2.metric("Kebutuhan Mingguan Dewasa (1x/mgg)", fmt_iu_bulat(res["mingguan_dewasa"]))
    w3.metric(f"TOTAL {factor_name} MINGGUAN", fmt_iu_bulat(res["mingguan_total"]))

    k1, k2, k3 = st.columns(3)
    k1.metric("Kebutuhan Bulanan Anak (4 mgg)", fmt_iu_bulat(res["bulanan_anak"]))
    k2.metric("Kebutuhan Bulanan Dewasa (4 mgg)", fmt_iu_bulat(res["bulanan_dewasa"]))
    k3.metric(f"TOTAL {factor_name} BULANAN", fmt_iu_bulat(res["bulanan_total"]))

    t1, t2, t3 = st.columns(3)
    t1.metric("Kebutuhan Tahunan Anak (52 mgg)", fmt_iu_bulat(res["tahunan_anak"]))
    t2.metric("Kebutuhan Tahunan Dewasa (52 mgg)", fmt_iu_bulat(res["tahunan_dewasa"]))
    t3.metric(f"TOTAL {factor_name} TAHUNAN", fmt_iu_bulat(res["tahunan_total"]))


# ------------------------------------------------------------------------------
# TAB 1: DASHBOARD SIMULASI
# ------------------------------------------------------------------------------
with tab1:
    st.subheader(f"Dashboard Ringkasan Simulasi — {selected_cabang}")

    col_d1, col_d2 = st.columns(2)
    with col_d1:
        st.markdown("##### 🅰️ Ringkasan Hemofilia A (Faktor VIII)")
        if res_a:
            a_m1, a_m2, a_m3 = st.columns(3)
            a_m1.metric("Total FVIII Mingguan", fmt_iu_bulat(res_a["mingguan_total"]))
            a_m2.metric("Total FVIII Bulanan", fmt_iu_bulat(res_a["bulanan_total"]))
            a_m3.metric("Total FVIII Tahunan", fmt_iu_bulat(res_a["tahunan_total"]))
            st.caption(
                f"Anak: {fmt_ribuan_bulat(res_a['jml_anak'])} org (Dosis {fmt_param(res_a['dosis_anak'])} IU/kg) | "
                f"Dewasa: {fmt_ribuan_bulat(res_a['jml_dewasa'])} org (Dosis {fmt_param(res_a['dosis_dewasa'])} IU/kg)"
            )
        else:
            st.warning(f"FVIII belum dihitung: {msg_a}")

    with col_d2:
        st.markdown("##### 🅱️ Ringkasan Hemofilia B (Faktor IX)")
        if res_b:
            b_m1, b_m2, b_m3 = st.columns(3)
            b_m1.metric("Total FIX Mingguan", fmt_iu_bulat(res_b["mingguan_total"]))
            b_m2.metric("Total FIX Bulanan", fmt_iu_bulat(res_b["bulanan_total"]))
            b_m3.metric("Total FIX Tahunan", fmt_iu_bulat(res_b["tahunan_total"]))
            st.caption(
                f"Anak: {fmt_ribuan_bulat(res_b['jml_anak'])} org (Dosis {fmt_param(res_b['dosis_anak'])} IU/kg) | "
                f"Dewasa: {fmt_ribuan_bulat(res_b['jml_dewasa'])} org (Dosis {fmt_param(res_b['dosis_dewasa'])} IU/kg)"
            )
        else:
            st.warning(f"FIX belum dihitung: {msg_b}")

    st.markdown("---")
    st.subheader("📈 Visualisasi Perbandingan Kebutuhan Obat")
    if res_a is not None or res_b is not None:
        fig_comp = plot_comparison_chart(res_a, res_b)
        st.pyplot(fig_comp)
    else:
        st.info(
            "Silakan lengkapi minimal salah satu form parameter simulasi (Hemofilia A atau Hemofilia B) di atas untuk menampilkan grafik perbandingan."
        )


# ------------------------------------------------------------------------------
# TAB 2: HEMOFILIA A (FAKTOR VIII)
# ------------------------------------------------------------------------------
with tab2:
    st.subheader(f"Detail Simulasi Hemofilia A (Faktor VIII) — {selected_cabang}")
    render_factor_summary(res_a, msg_a, "FVIII", "Hemofilia A")

    if res_a is not None:
        st.markdown("---")
        st.subheader("Grafik Estimasi Kebutuhan Faktor VIII (FVIII)")
        fig_a = plot_single_factor_chart(res_a, "FVIII", ("#2B6CB0", "#1A365D"))
        st.pyplot(fig_a)


# ------------------------------------------------------------------------------
# TAB 3: HEMOFILIA B (FAKTOR IX)
# ------------------------------------------------------------------------------
with tab3:
    st.subheader(f"Detail Simulasi Hemofilia B (Faktor IX) — {selected_cabang}")
    render_factor_summary(res_b, msg_b, "FIX", "Hemofilia B")

    if res_b is not None:
        st.markdown("---")
        st.subheader("Grafik Estimasi Kebutuhan Faktor IX (FIX)")
        fig_b = plot_single_factor_chart(res_b, "FIX", ("#38A169", "#1C4532"))
        st.pyplot(fig_b)


# ------------------------------------------------------------------------------
# TAB 4: REKAPITULASI KEBUTUHAN OBAT
# ------------------------------------------------------------------------------
with tab4:
    st.subheader(f"Tabel Rekapitulasi Kebutuhan Obat — {selected_cabang}")
    df_recap = build_recap_dataframe(res_a, res_b)

    if df_recap.empty:
        st.info(
            "Belum ada hasil simulasi untuk direkapitulasi. Mohon lengkapi parameter input terlebih dahulu."
        )
    else:
        st.caption(
            "Catatan: Total kebutuhan Faktor VIII (FVIII) dan Faktor IX (FIX) dipisahkan pada baris masing-masing karena merupakan dua jenis konsentrat obat yang berbeda."
        )

        # Format seluruh kolom numerik tabel menjadi angka bulat dengan pemisah ribuan titik (.)
        df_recap_display = df_recap.copy()
        num_cols = [
            "Jumlah Pasien",
            "Dosis IU/kgBB",
            "BB Rata-rata (kg)",
            "Kebutuhan Mingguan (IU)",
            "Kebutuhan Bulanan (IU)",
            "Kebutuhan Tahunan (IU)",
        ]
        for col in num_cols:
            df_recap_display[col] = df_recap_display[col].apply(fmt_ribuan_bulat)

        def highlight_total_rows(row):
            if "TOTAL" in str(row["Jenis Hemofilia"]).upper():
                return ["background-color: #E8F4F8; font-weight: bold"] * len(row)
            return [""] * len(row)

        styled_recap = df_recap_display.style.apply(highlight_total_rows, axis=1)
        st.dataframe(styled_recap, use_container_width=True, hide_index=True)

        if res_a is not None and res_b is not None:
            st.markdown("---")
            st.subheader("Grafik Perbandingan Total Kebutuhan FVIII vs FIX")
            st.pyplot(plot_comparison_chart(res_a, res_b))


# ------------------------------------------------------------------------------
# TAB 5: UNDUH LAPORAN
# ------------------------------------------------------------------------------
with tab5:
    st.subheader(f"Ekspor Laporan Hasil Simulasi (Excel) — {selected_cabang}")

    if res_a is None and res_b is None:
        st.warning(
            "Tombol unduh laporan akan aktif setelah minimal satu simulasi (Hemofilia A atau Hemofilia B) memiliki parameter lengkap."
        )
    else:
        sim_now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        excel_bytes = generate_excel_report(
            res_a=res_a,
            res_b=res_b,
            counts=counts,
            selected_cabang=selected_cabang,
            sim_timestamp=sim_now,
        )

        cabang_slug = selected_cabang.lower().replace(" ", "_")
        date_slug = datetime.datetime.now().strftime("%Y%m%d")
        file_name = f"simulasi_kebutuhan_obat_{cabang_slug}_{date_slug}.xlsx"

        st.markdown(
            """
            File Excel (`.xlsx`) yang dihasilkan mencakup **4 lembar kerja (sheet)**:
            1. **Ringkasan Simulasi**: Perbandingan kebutuhan mingguan, bulanan (4 minggu), dan tahunan (52 minggu) FVIII dan FIX.
            2. **Rincian Hemofilia A**: Detail perhitungan mingguan, bulanan, dan tahunan Faktor VIII.
            3. **Rincian Hemofilia B**: Detail perhitungan mingguan, bulanan, dan tahunan Faktor IX.
            4. **Parameter Simulasi**: Dokumentasi filter cabang, populasi pasien, dosis, berat badan, dan asumsi simulasi.
            """
        )

        st.download_button(
            label=f"📥 Unduh Laporan Simulasi Excel (.xlsx) - {selected_cabang}",
            data=excel_bytes,
            file_name=file_name,
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            type="primary",
        )
