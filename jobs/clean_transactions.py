"""RustFS'teki ham mağaza işlemlerini temizler ve PostgreSQL'e full load yazar."""
import io
import os

import boto3
import pandas as pd
import psycopg2
from botocore.config import Config

BUCKET = "dataops-bronze"
KEY = "raw/dirty_store_transactions.csv"
TABLE = "public.clean_data_transactions"

COLUMNS = ["store_id", "store_location", "product_category", "product_id",
           "mrp", "cp", "discount", "sp", "date"]
PRICES = ["mrp", "cp", "discount", "sp"]
DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    store_id         varchar(10)   NOT NULL,
    store_location   varchar(50)   NOT NULL,
    product_category varchar(50)   NOT NULL,
    product_id       varchar(20)   NOT NULL,
    mrp              numeric(10,2) NOT NULL,
    cp               numeric(10,2) NOT NULL,
    discount         numeric(10,2) NOT NULL,
    sp               numeric(10,2) NOT NULL,
    "date"           date          NOT NULL
)"""


def extract() -> pd.DataFrame:
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    body = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    # Her şeyi metin oku: "$31" gibi değerleri biz dönüştüreceğiz.
    return pd.read_csv(io.BytesIO(body), dtype=str)


def clean(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.rename(columns=lambda c: c.strip().lower())
    missing = set(COLUMNS) - set(df.columns)
    if missing:
        raise ValueError(f"Beklenen kolonlar yok: {sorted(missing)}")
    df = df[COLUMNS].copy()

    # 1) Metin: "New York(" -> "New York", "72619323C" / "52503356^" -> sadece rakamlar
    df["store_id"] = df["store_id"].str.replace(r"[^A-Za-z0-9]", "", regex=True).str.upper()
    for col in ("store_location", "product_category"):
        df[col] = (df[col].str.replace(r"[^A-Za-z ]", "", regex=True)
                   .str.replace(r"\s+", " ", regex=True).str.strip().str.title())
    df["product_id"] = df["product_id"].str.replace(r"\D", "", regex=True)

    # 2) Tipler: "$20.77" -> 20.77; çevrilemeyen değerler eksik sayılır
    for col in PRICES:
        df[col] = pd.to_numeric(df[col].str.replace(r"[$,\s]", "", regex=True), errors="coerce")
    df["date"] = pd.to_datetime(df["date"].str.strip(), format="%Y-%m-%d", errors="coerce")

    # 3) Eksikler: sp = mrp - discount kuralından hesaplanabileni doldur, kalanı at
    df["sp"] = df["sp"].fillna(df["mrp"] - df["discount"])
    df["discount"] = df["discount"].fillna(df["mrp"] - df["sp"])
    df["mrp"] = df["mrp"].fillna(df["sp"] + df["discount"])
    df[PRICES] = df[PRICES].round(2)
    df = df.replace("", pd.NA)
    before = len(df)
    df = df.dropna()
    print(f"Eksik/bozuk değer nedeniyle atılan: {before - len(df):,}")

    # 4) Mantıksız fiyatlar
    before = len(df)
    df = df[(df["mrp"] > 0) & (df["cp"] >= 0) & (df["discount"] >= 0) & (df["sp"] >= 0)]
    print(f"Geçersiz fiyat nedeniyle atılan: {before - len(df):,}")

    # 5) Tekrarlar: temizlikten SONRA, yoksa "Miami*" ile "Miami" ayrı sanılır
    before = len(df)
    df = df.drop_duplicates().reset_index(drop=True)
    print(f"Tekrar olduğu için atılan: {before - len(df):,}")

    if df.empty:
        raise ValueError("Temizlik sonrası hiç satır kalmadı, tabloya dokunulmuyor.")
    return df


def load(df: pd.DataFrame) -> None:
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False, date_format="%Y-%m-%d")
    buffer.seek(0)
    conn = psycopg2.connect(
        host=os.environ["PG_HOST"], port=os.environ["PG_PORT"], dbname=os.environ["PG_DB"],
        user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"],
    )
    try:
        # Tek transaction: hata olursa eski veri yerinde kalır.
        with conn, conn.cursor() as cur:
            cur.execute(DDL)
            cur.execute(f"TRUNCATE {TABLE}")
            cols = ", ".join(f'"{c}"' for c in COLUMNS)
            cur.copy_expert(f"COPY {TABLE} ({cols}) FROM STDIN WITH (FORMAT csv)", buffer)
            cur.execute(f"SELECT count(*) FROM {TABLE}")
            loaded = cur.fetchone()[0]
            if loaded != len(df):
                raise RuntimeError(f"{len(df)} satır bekleniyordu, {loaded} yazıldı")
    finally:
        conn.close()
    print(f"{TABLE} tablosuna yazılan: {loaded:,}")


if __name__ == "__main__":
    raw = extract()
    print(f"Okunan ham satır: {len(raw):,}")
    load(clean(raw))
