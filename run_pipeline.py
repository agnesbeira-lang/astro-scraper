"""Pipeline harian: scrape Astro -> arsip Google Drive -> bangun ulang master_astro + v_compare.

BigQuery Sandbox menghapus tabel/view/partisi setelah 60 hari. Karena itu master_astro (tanpa
partisi) dan v_compare dibuat ulang SETIAP HARI dari arsip Drive.

Secret yang dibaca dari environment variable:
  ASTRO_DEVICE_ID      x-device-id dari browser (opsional, kalau kosong memakai ID acak)
  GCP_SA_KEY           isi file JSON service account BigQuery
  DRIVE_CLIENT_ID, DRIVE_CLIENT_SECRET, DRIVE_REFRESH_TOKEN   arsip Google Drive (WAJIB)
"""
import io
import json
import logging
import os
import re
import sys
import time
from datetime import date, timedelta

import pandas as pd
from google.api_core.exceptions import NotFound
from google.auth.transport.requests import Request
from google.cloud import bigquery
from google.oauth2 import service_account
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

import astro_scraper as S

PROJECT = os.getenv("BQ_PROJECT", "marketplace-tracker-513006")
DATASET = os.getenv("BQ_DATASET", "daily_astro")
TABLE = os.getenv("BQ_TABLE", "master_astro")
TABLE_ID = f"{PROJECT}.{DATASET}.{TABLE}"
STAGING_ID = f"{TABLE_ID}_staging"
VIEWS = ["v_master", "v_compare"]                      # urutan penting: v_compare membaca v_master
MAPPING_ID = f"{PROJECT}.mapping.mapping-brand-kategori"
DAYS_KEEP = int(os.getenv("DAYS_KEEP", "180"))          # batas histori agar tetap di kuota gratis
MIN_ROWS = int(os.getenv("MIN_ROWS", "1000"))          # pengaman: tolak hasil scrape yang terlalu sedikit
DRIVE_FOLDER_NAME = os.getenv("DRIVE_FOLDER_NAME", "astro-scrape")
DRIVE_SCOPES = ["https://www.googleapis.com/auth/drive.file"]
# Folder lama "ASTRO/Scraped Files" (file manual astro-DD-MM-YYYY.csv), dibaca lewat service account
LEGACY_FOLDER_ID = os.getenv("LEGACY_FOLDER_ID", "1-axdPG8mjiaOKu7dT0zAam9Eef6FeJow")

FIRST = ["scrape_date", "location_id", "product_id", "product_name", "product_url", "pack_size",
         "normal_price", "discount_price", "selling_price", "discount_pct_calc"]
NUMERIC = ["product_id", "normal_price", "discount_price", "selling_price",
           "product_price", "product_discount_price"]

logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pipeline")


# ── DataFrame hasil scrape ─────────────────────────────────────────────────
def build_dataframe(found):
    df = pd.DataFrame(list(found.values()))
    df = df[FIRST + sorted(c for c in df.columns if c not in FIRST)]
    for c in NUMERIC:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").round().astype("Int64")
    return df.sort_values(["location_id", "product_id"]).reset_index(drop=True)


# ── BigQuery ───────────────────────────────────────────────────────────────
def bq_client():
    key = os.getenv("GCP_SA_KEY")
    if key:
        creds = service_account.Credentials.from_service_account_info(
            json.loads(key), scopes=["https://www.googleapis.com/auth/bigquery"])
        return bigquery.Client(project=PROJECT, credentials=creds)
    return bigquery.Client(project=PROJECT)       # fallback: kredensial lokal (gcloud auth)


def _to_bool(v):
    if pd.isna(v):
        return None
    return "true" if str(v).strip().lower() in {"true", "1", "t", "yes", "y"} else "false"


def conform(df, schema):
    """Samakan kolom df dengan schema (nama, urutan, tipe).
    CSV load di BigQuery mencocokkan kolom berdasarkan URUTAN, jadi urutan harus persis sama."""
    lower_map = {c.lower(): c for c in df.columns}
    out = pd.DataFrame(index=df.index)
    for f in schema:
        src = f.name if f.name in df.columns else lower_map.get(f.name.lower())
        if src is None:
            out[f.name] = pd.Series([None] * len(df), index=df.index, dtype="object")
            continue
        s = df[src]
        t = f.field_type.upper()
        if t in ("INTEGER", "INT64"):
            out[f.name] = pd.to_numeric(s, errors="coerce").round().astype("Int64")
        elif t in ("FLOAT", "FLOAT64", "NUMERIC", "BIGNUMERIC"):
            out[f.name] = pd.to_numeric(s, errors="coerce")
        elif t in ("BOOLEAN", "BOOL"):
            out[f.name] = s.map(_to_bool).astype("string")
        else:
            out[f.name] = s.astype("string")
    return out


def table_schema(client, columns):
    """Pakai schema master_astro yang ada. Kalau sudah hilang, buat dari nama kolom."""
    try:
        return client.get_table(TABLE_ID).schema
    except NotFound:
        if not columns:
            raise                                  # mode REBUILD_ONLY butuh master_astro
        def kind(c):
            if c == "scrape_date":
                return "DATE"
            if c in NUMERIC or c == "location_id":
                return "INTEGER"
            return "FLOAT" if c == "discount_pct_calc" else "STRING"
        return [bigquery.SchemaField(c, kind(c)) for c in columns]


def refresh_table(client, table_id):
    """Salin ulang tabel yang punya tanggal expired supaya umurnya mulai dari nol lagi."""
    backup = f"{table_id}_backup"
    try:
        table = client.get_table(table_id)
    except NotFound:
        client.copy_table(backup, table_id).result()   # pulihkan dari backup; error kalau tidak ada
        return
    if table.table_type != "TABLE" or table.expires is None:
        return
    client.delete_table(backup, not_found_ok=True)
    client.copy_table(table_id, backup).result()
    client.delete_table(table_id)
    client.copy_table(backup, table_id).result()


def legacy_files(cutoff):
    """Return (service, {tanggal: file_id}) dari folder lama. Gagal akses hanya memberi peringatan."""
    try:
        info = json.loads(os.environ["GCP_SA_KEY"])
        creds = service_account.Credentials.from_service_account_info(
            info, scopes=["https://www.googleapis.com/auth/drive.readonly"])
        svc = build("drive", "v3", credentials=creds, cache_discovery=False)
        found, token = {}, None
        while True:
            r = svc.files().list(q=f"'{LEGACY_FOLDER_ID}' in parents and trashed=false",
                                 fields="nextPageToken, files(id,name)", pageSize=1000, pageToken=token,
                                 supportsAllDrives=True, includeItemsFromAllDrives=True).execute()
            for f in r.get("files", []):
                m = re.match(r"^astro-(\d{2})-(\d{2})-(\d{4})\.csv$", f["name"])
                if m:
                    day = f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
                    if day >= cutoff:
                        found[day] = f["id"]
            token = r.get("nextPageToken")
            if not token:
                break
        if not found:
            log.warning("Folder lama kosong/tidak terlihat. Share sebagai Viewer ke: %s", info.get("client_email"))
        return svc, found
    except Exception:
        log.exception("Folder lama TIDAK bisa dibaca (cek share folder dan Drive API)")
        return None, {}


def ensure_mapping(client, location):
    """Mapping brand/kategori: dari mapping.csv di repo; kalau tidak ada, pakai tabel yang ada."""
    cols = ["brand_id", "product_id", "brand", "kategori", "type"]
    schema = [bigquery.SchemaField(c, "STRING") for c in cols]
    if os.path.exists("mapping.csv"):
        client.create_dataset(bigquery.Dataset(f"{PROJECT}.mapping"), exists_ok=True)
        df = pd.read_csv("mapping.csv", dtype=str, sep=None, engine="python", encoding="utf-8-sig")
        df.columns = [c.strip().lower() for c in df.columns]
        lacking = [c for c in cols if c not in df.columns]
        if lacking or df.empty:
            raise RuntimeError(f"mapping.csv kosong atau kolomnya kurang: {lacking}")
        client.delete_table(MAPPING_ID, not_found_ok=True)
        cfg = bigquery.LoadJobConfig(schema=schema, source_format=bigquery.SourceFormat.CSV,
                                     skip_leading_rows=1, allow_quoted_newlines=True)
        buf = io.BytesIO(df[cols].to_csv(index=False).encode("utf-8"))
        client.load_table_from_file(buf, MAPPING_ID, job_config=cfg, location=location).result()
        log.info("Mapping dimuat dari mapping.csv: %s baris", len(df))
        return
    try:
        refresh_table(client, MAPPING_ID)
    except NotFound:
        client.create_dataset(bigquery.Dataset(f"{PROJECT}.mapping"), exists_ok=True)
        client.create_table(bigquery.Table(MAPPING_ID, schema=schema), exists_ok=True)
        print("::warning::Tabel mapping hilang. Dibuat KOSONG: brand/kategori/grup akan kosong. Upload mapping.csv.")


def rebuild_bigquery(svc, folder_id, columns):
    client = bq_client()
    location = client.get_dataset(f"{PROJECT}.{DATASET}").location
    schema = table_schema(client, columns)
    cutoff = str(date.fromisoformat(S.TODAY) - timedelta(days=DAYS_KEEP - 1))

    files, token = {}, None
    while True:
        r = svc.files().list(q=f"'{folder_id}' in parents and trashed=false",
                             fields="nextPageToken, files(id,name)", pageSize=1000,
                             pageToken=token).execute()
        for f in r.get("files", []):
            m = re.match(r"^astro_(\d{4}-\d{2}-\d{2})\.csv\.gz$", f["name"])
            if m and m.group(1) >= cutoff:
                files[m.group(1)] = f["id"]
        token = r.get("nextPageToken")
        if not token:
            break
    if columns and S.TODAY not in files:
        raise RuntimeError("File hari ini tidak ditemukan di Drive")

    old_svc, old_files = legacy_files(cutoff)

    # 1) muat semua file ke tabel staging, satu per satu (arsip pipeline menang atas folder lama)
    sources = {d: (old_svc, i, None) for d, i in old_files.items()}
    sources.update({d: (svc, i, "gzip") for d, i in files.items()})
    client.delete_table(STAGING_ID, not_found_ok=True)
    loaded = set()
    for day in sorted(sources):
        service, file_id, compression = sources[day]
        raw = service.files().get_media(fileId=file_id).execute()
        df = pd.read_csv(io.BytesIO(raw), compression=compression, dtype=str)
        if compression is None:                    # file lama: cek kolom, tanggal dari nama file
            cols = {c.lower() for c in df.columns}
            lacking = {"product_id", "selling_price", "brandid"} - cols
            if lacking:
                log.warning("File lama %s dilewati, kolom tidak ada: %s. Kolomnya: %s",
                            day, sorted(lacking), list(df.columns))
                continue
            df = df.drop(columns=[c for c in df.columns if c.lower() == "scrape_date"])
            df["scrape_date"] = day
        buf = io.BytesIO(conform(df, schema).to_csv(index=False).encode("utf-8"))
        cfg = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV, skip_leading_rows=1, schema=schema,
            allow_quoted_newlines=True, write_disposition="WRITE_APPEND")
        client.load_table_from_file(buf, STAGING_ID, job_config=cfg, location=location).result()
        loaded.add(day)
        log.info("Dimuat %s: %s baris", day, len(df))

    # 2) tanggal yang hanya ada di BigQuery (tidak ada di Drive) disalin dari tabel lama
    try:
        sql = f"SELECT DISTINCT CAST(scrape_date AS STRING) d FROM `{TABLE_ID}`"
        old = {r.d for r in client.query(sql, location=location).result()}
    except NotFound:
        old = set()
    missing = sorted(d for d in old if d and d >= cutoff and d not in loaded)
    if missing:
        cols = ", ".join(f"`{f.name}`" for f in schema)
        dates = ", ".join(f"'{d}'" for d in missing)
        cfg = bigquery.QueryJobConfig(destination=STAGING_ID, write_disposition="WRITE_APPEND")
        client.query(f"SELECT {cols} FROM `{TABLE_ID}` WHERE CAST(scrape_date AS STRING) IN ({dates})",
                     job_config=cfg, location=location).result()
        log.info("Disalin dari master lama: %s", missing)

    # 3) ganti master_astro dengan isi staging (umur 60 hari mulai dari nol lagi)
    client.delete_table(TABLE_ID, not_found_ok=True)
    client.copy_table(STAGING_ID, TABLE_ID, location=location).result()
    client.delete_table(STAGING_ID, not_found_ok=True)

    # 4) perpanjang umur tabel mapping, lalu buat ulang view
    ensure_mapping(client, location)
    for name in VIEWS:
        with open(f"{name}.sql", encoding="utf-8") as fh:
            select = fh.read().strip().rstrip(";")
        view_id = f"{PROJECT}.{DATASET}.{name}"
        client.delete_table(view_id, not_found_ok=True)
        client.query(f"CREATE VIEW `{view_id}` AS {select}").result()   # lokasi ditentukan otomatis
    log.info("BigQuery OK: %s hari, %s s/d %s", len(loaded | set(missing)), min(loaded | set(missing)), max(loaded))


# ── Google Drive (arsip) ───────────────────────────────────────────────────
def drive_service():
    creds = Credentials(
        None,
        refresh_token=os.environ["DRIVE_REFRESH_TOKEN"],
        token_uri="https://oauth2.googleapis.com/token",
        client_id=os.environ["DRIVE_CLIENT_ID"],
        client_secret=os.environ["DRIVE_CLIENT_SECRET"],
        scopes=DRIVE_SCOPES,
    )
    creds.refresh(Request())
    return build("drive", "v3", credentials=creds, cache_discovery=False)


def get_or_create_folder(svc, name):
    # scope drive.file hanya melihat folder buatan aplikasi ini, jadi folder dibuat otomatis
    q = f"name='{name}' and mimeType='application/vnd.google-apps.folder' and trashed=false"
    found = svc.files().list(q=q, fields="files(id)", pageSize=1).execute().get("files", [])
    if found:
        return found[0]["id"]
    meta = {"name": name, "mimeType": "application/vnd.google-apps.folder"}
    return svc.files().create(body=meta, fields="id").execute()["id"]


def upload_drive(path):
    svc = drive_service()
    folder_id = get_or_create_folder(svc, DRIVE_FOLDER_NAME)
    name = os.path.basename(path)
    q = f"name='{name}' and '{folder_id}' in parents and trashed=false"
    existing = svc.files().list(q=q, fields="files(id)", pageSize=1).execute().get("files", [])
    media = MediaFileUpload(path, mimetype="application/gzip", resumable=True)
    if existing:                                   # jalan ulang di hari yang sama = timpa, bukan dobel
        svc.files().update(fileId=existing[0]["id"], media_body=media).execute()
    else:
        svc.files().create(body={"name": name, "parents": [folder_id]},
                           media_body=media, fields="id").execute()
    log.info("Drive OK: %s", name)
    return svc, folder_id


# ── Main ───────────────────────────────────────────────────────────────────
def main():
    if os.getenv("REBUILD_ONLY") == "true":        # tanpa scraping: hanya bangun ulang dari Drive
        svc = drive_service()
        rebuild_bigquery(svc, get_or_create_folder(svc, DRIVE_FOLDER_NAME), [])
        return
    t0 = time.time()
    log.info("Mulai scrape %s", S.TODAY)
    found = S.run_crawl()
    df = build_dataframe(found)
    log.info("Scrape selesai: %s baris, %s kolom, %.1f menit", len(df), df.shape[1], (time.time() - t0) / 60)

    if S.BUDGET_HIT:
        log.warning("Sapuan dihentikan oleh batas waktu (ASTRO_TIME_BUDGET_MIN): hasil mungkin belum lengkap")

    if len(df) < MIN_ROWS:
        raise RuntimeError(f"Hanya {len(df)} baris (< {MIN_ROWS}). Kemungkinan diblokir/terpotong, "
                           "data TIDAK dimuat.")

    path = os.path.join(S.OUT_DIR, f"astro_{S.TODAY}.csv.gz")
    df.to_csv(path, index=False, compression="gzip", encoding="utf-8")
    svc, folder_id = upload_drive(path)            # Drive dulu: sumber untuk BigQuery
    rebuild_bigquery(svc, folder_id, list(df.columns))
    log.info("Pipeline selesai tanpa error")


if __name__ == "__main__":
    main()
