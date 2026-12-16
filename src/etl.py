"""Перенос одного пакета покупок: MinIO → stg → ods.

Инкремент — это пакет batch_id, а не полная перезапись истории.
Прогресс лежит в stg.batch. Повтор того же пакета заменяет только его
сырые строки и не добавляет покупки, которые уже есть в ods.
"""

from __future__ import annotations

import os
import re
from io import BytesIO
from pathlib import Path

import boto3
import pandas as pd
import psycopg2
from botocore.client import Config
from dotenv import load_dotenv
from psycopg2.extras import execute_values

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "shopdb"),
    "user": os.getenv("POSTGRES_USER", "shop"),
    "password": os.getenv("POSTGRES_PASSWORD", "shop_password"),
}

S3_CONFIG = {
    "endpoint_url": os.getenv("S3_ENDPOINT_URL", "http://127.0.0.1:9000"),
    "aws_access_key_id": os.getenv("MINIO_ROOT_USER", "minioadmin"),
    "aws_secret_access_key": os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    "region_name": os.getenv("S3_REGION", "us-east-1"),
    "config": Config(signature_version="s3v4", s3={"addressing_style": "path"}),
}

BUCKET_NAME = os.getenv("S3_BUCKET", "shop-data")
SOURCE_COLUMNS = [
    "store_name",
    "address",
    "product_name",
    "price",
    "quantity",
    "amount",
    "purchased_at",
]
SAMPLE_BATCHES = ("batch_2026-01-01", "batch_2026-01-02")
BATCH_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

# Имена таблиц не приходят от пользователя: только этот список попадает в SQL.
QUALITY_TABLES = {
    "ods.purchase": "ods.purchase",
    "purchase_probe": "purchase_probe",
}

LAYER_QUERIES = {
    "batch": """
        SELECT batch_id, source_key, row_count, rejected_count, loaded_at, transformed_at
        FROM stg.batch
        ORDER BY batch_id
    """,
    "purchase_raw": """
        SELECT batch_id, line_no, store_name, address, product_name,
               price, quantity, amount, purchased_at
        FROM stg.purchase_raw
        ORDER BY batch_id, line_no
    """,
    "reject": """
        SELECT batch_id, line_no, store_name, product_name, price, quantity,
               purchased_at, reason
        FROM stg.reject
        ORDER BY batch_id, line_no
    """,
    "store": "SELECT id, name, address, created_at FROM ods.store ORDER BY id",
    "product": """
        SELECT id, store_id, name, price, created_at
        FROM ods.product
        ORDER BY id
    """,
    "purchase": """
        SELECT id, product_id, quantity, amount, purchased_at, batch_id
        FROM ods.purchase
        ORDER BY id
    """,
}

COUNT_TABLES = {
    "batch": "stg.batch",
    "purchase_raw": "stg.purchase_raw",
    "reject": "stg.reject",
    "store": "ods.store",
    "product": "ods.product",
    "purchase": "ods.purchase",
}


class QualityError(RuntimeError):
    """Критическая проверка качества: задача Airflow должна завершиться failed."""


def validate_batch_id(batch_id: str) -> str:
    value = (batch_id or "").strip()
    if not BATCH_ID_RE.fullmatch(value):
        raise ValueError(
            "batch_id должен состоять из букв, цифр, точки, _ или - "
            f"и не содержать путь: {batch_id!r}"
        )
    return value


def source_key(batch_id: str) -> str:
    return f"raw/batches/{validate_batch_id(batch_id)}.csv"


def s3_client():
    return boto3.client("s3", **S3_CONFIG)


def connect():
    return psycopg2.connect(**PG_CONFIG, connect_timeout=5)


def check_s3() -> tuple[bool, str]:
    try:
        s3_client().list_buckets()
    except Exception as exc:
        return False, f"MinIO недоступен: {exc}"
    return True, "MinIO отвечает"


def check_postgres() -> tuple[bool, str]:
    try:
        conn = connect()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        finally:
            conn.close()
    except Exception as exc:
        return False, f"PostgreSQL недоступен: {exc}"
    target = f"{PG_CONFIG['host']}:{PG_CONFIG['port']} / {PG_CONFIG['dbname']}"
    return True, f"PostgreSQL {target}"


def _text(value):
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return text or None


def _add_reason(reasons: pd.Series, mask: pd.Series, text: str) -> None:
    mask = mask.fillna(False)
    empty = mask & reasons.eq("")
    filled = mask & ~reasons.eq("")
    reasons.loc[empty] = text
    reasons.loc[filled] = reasons.loc[filled].astype(str) + "; " + text


def transform(df_raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Очистить кадр. amount всегда считается заново как price * quantity."""
    rejected_columns = ["line_no", *SOURCE_COLUMNS, "reason"]
    if df_raw is None or df_raw.empty:
        return (
            pd.DataFrame(columns=["line_no", *SOURCE_COLUMNS]),
            pd.DataFrame(columns=rejected_columns),
        )

    df = df_raw.copy()
    df.columns = df.columns.str.strip()
    missing = [column for column in SOURCE_COLUMNS if column not in df.columns]
    if missing:
        raise ValueError(f"В CSV нет колонок: {', '.join(missing)}")

    df = df.reset_index(drop=True)
    if "line_no" in df.columns:
        line_no = pd.to_numeric(df["line_no"], errors="coerce")
    else:
        line_no = pd.Series(range(1, len(df) + 1), index=df.index)
    df["line_no"] = line_no

    for column in ("store_name", "address", "product_name"):
        df[column] = df[column].astype("string").str.strip()
        df.loc[df[column].eq(""), column] = pd.NA

    shown = df[SOURCE_COLUMNS].copy()
    df["price"] = pd.to_numeric(df["price"], errors="coerce")
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["purchased_at"] = pd.to_datetime(df["purchased_at"], errors="coerce")

    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")
    _add_reason(reasons, df["store_name"].isna(), "пустое название магазина")
    _add_reason(reasons, df["product_name"].isna(), "пустое название товара")
    _add_reason(reasons, df["price"].isna(), "некорректная цена")
    _add_reason(reasons, df["price"].notna() & df["price"].lt(0), "отрицательная цена")
    _add_reason(reasons, df["quantity"].isna(), "некорректное количество")
    whole = df["quantity"].notna() & df["quantity"].mod(1).eq(0)
    _add_reason(
        reasons,
        df["quantity"].notna() & ~df["quantity"].mod(1).eq(0),
        "количество не целое",
    )
    _add_reason(reasons, whole & df["quantity"].le(0), "количество должно быть больше 0")
    _add_reason(reasons, df["purchased_at"].isna(), "некорректная дата")

    passed = reasons.eq("")
    if passed.any():
        duplicated = df.loc[passed].duplicated(
            ["store_name", "product_name", "purchased_at"],
            keep="first",
        )
        duplicate_mask = pd.Series(False, index=df.index)
        duplicate_mask.loc[passed] = duplicated.to_numpy()
        _add_reason(reasons, duplicate_mask, "повтор той же покупки")

    clean = df.loc[reasons.eq("")].copy()
    if not clean.empty:
        clean["quantity"] = clean["quantity"].astype(int)
        clean["price"] = clean["price"].round(2)
        clean["amount"] = (clean["price"] * clean["quantity"]).round(2)
        clean["address"] = clean["address"].astype(object).where(clean["address"].notna(), None)
        clean["line_no"] = clean["line_no"].astype(int)
    clean = clean[["line_no", *SOURCE_COLUMNS]].reset_index(drop=True)

    rejected = shown.loc[reasons.ne("")].copy()
    rejected.insert(0, "line_no", line_no.loc[rejected.index].astype("Int64").to_numpy())
    rejected["reason"] = reasons.loc[reasons.ne("")].to_numpy()
    rejected = rejected.reset_index(drop=True)
    return clean, rejected


def _counts(cur) -> dict[str, int]:
    totals = {}
    for name, table in COUNT_TABLES.items():
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        totals[name] = int(cur.fetchone()[0])
    return totals


def extract_batch(batch_id: str) -> dict:
    """Скачать один объект и заменить сырые строки только этого пакета."""
    batch_id = validate_batch_id(batch_id)
    key = source_key(batch_id)
    payload = s3_client().get_object(Bucket=BUCKET_NAME, Key=key)["Body"].read()
    frame = pd.read_csv(BytesIO(payload), dtype=str)
    frame.columns = frame.columns.str.strip()
    missing = [column for column in SOURCE_COLUMNS if column not in frame.columns]
    if missing:
        raise ValueError(f"В CSV нет колонок: {', '.join(missing)}")
    frame = frame[SOURCE_COLUMNS]
    records = []
    for line_no, row in enumerate(frame.itertuples(index=False), start=1):
        records.append((batch_id, line_no, *(_text(value) for value in row)))

    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM stg.purchase_raw WHERE batch_id = %s",
                    (batch_id,),
                )
                previous = int(cur.fetchone()[0])
                cur.execute(
                    """
                    INSERT INTO stg.batch (batch_id, source_key, loaded_at, row_count)
                    VALUES (%s, %s, NOW(), %s)
                    ON CONFLICT (batch_id) DO UPDATE
                    SET source_key = EXCLUDED.source_key,
                        loaded_at = NOW(),
                        row_count = EXCLUDED.row_count
                    """,
                    (batch_id, key, len(records)),
                )
                cur.execute(
                    "DELETE FROM stg.purchase_raw WHERE batch_id = %s",
                    (batch_id,),
                )
                if records:
                    execute_values(
                        cur,
                        """
                        INSERT INTO stg.purchase_raw (
                            batch_id, line_no, store_name, address, product_name,
                            price, quantity, amount, purchased_at
                        ) VALUES %s
                        """,
                        records,
                    )
                after_batch = len(records)
                totals = _counts(cur)
    finally:
        conn.close()

    return {
        "batch_id": batch_id,
        "source_key": key,
        "rows": after_batch,
        "previous_rows": previous,
        "totals": totals,
    }


def _insert_ods(cur, clean: pd.DataFrame, batch_id: str) -> None:
    stores = clean[["store_name", "address"]].drop_duplicates("store_name")
    store_rows = [
        (str(row.store_name), _text(row.address))
        for row in stores.itertuples(index=False)
    ]
    execute_values(
        cur,
        """
        INSERT INTO ods.store (name, address)
        VALUES %s
        ON CONFLICT (name) DO NOTHING
        """,
        store_rows,
    )
    cur.execute("SELECT id, name FROM ods.store")
    store_ids = {name: store_id for store_id, name in cur.fetchall()}

    products = clean[["store_name", "product_name", "price"]].drop_duplicates(
        ["store_name", "product_name"]
    )
    product_rows = [
        (store_ids[str(row.store_name)], str(row.product_name), float(row.price))
        for row in products.itertuples(index=False)
    ]
    execute_values(
        cur,
        """
        INSERT INTO ods.product (store_id, name, price)
        VALUES %s
        ON CONFLICT (store_id, name) DO NOTHING
        """,
        product_rows,
    )
    cur.execute("SELECT id, store_id, name FROM ods.product")
    product_ids = {
        (store_id, name): product_id
        for product_id, store_id, name in cur.fetchall()
    }

    purchase_rows = []
    for row in clean.itertuples(index=False):
        purchased_at = row.purchased_at
        if hasattr(purchased_at, "to_pydatetime"):
            purchased_at = purchased_at.to_pydatetime()
        purchase_rows.append(
            (
                product_ids[(store_ids[str(row.store_name)], str(row.product_name))],
                int(row.quantity),
                float(row.amount),
                purchased_at,
                batch_id,
            )
        )
    execute_values(
        cur,
        """
        INSERT INTO ods.purchase (product_id, quantity, amount, purchased_at, batch_id)
        VALUES %s
        ON CONFLICT (product_id, purchased_at) DO NOTHING
        """,
        purchase_rows,
    )


def transform_batch(batch_id: str) -> dict:
    """Прочитать stg одного пакета, записать карантин и новые строки ods."""
    batch_id = validate_batch_id(batch_id)
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM stg.batch WHERE batch_id = %s", (batch_id,))
                if cur.fetchone() is None:
                    raise RuntimeError(
                        f"Пакет {batch_id} нет в stg.batch. Сначала нужен extract."
                    )
                cur.execute(
                    """
                    SELECT line_no, store_name, address, product_name,
                           price, quantity, amount, purchased_at
                    FROM stg.purchase_raw
                    WHERE batch_id = %s
                    ORDER BY line_no
                    """,
                    (batch_id,),
                )
                raw = pd.DataFrame(
                    cur.fetchall(),
                    columns=[desc[0] for desc in cur.description],
                )
                clean, rejected = transform(raw)
                before = _counts(cur)
                cur.execute("DELETE FROM stg.reject WHERE batch_id = %s", (batch_id,))
                if not rejected.empty:
                    reject_rows = [
                        (
                            batch_id,
                            int(row.line_no),
                            _text(row.store_name),
                            _text(row.address),
                            _text(row.product_name),
                            _text(row.price),
                            _text(row.quantity),
                            _text(row.amount),
                            _text(row.purchased_at),
                            str(row.reason),
                        )
                        for row in rejected.itertuples(index=False)
                    ]
                    execute_values(
                        cur,
                        """
                        INSERT INTO stg.reject (
                            batch_id, line_no, store_name, address, product_name,
                            price, quantity, amount, purchased_at, reason
                        ) VALUES %s
                        """,
                        reject_rows,
                    )
                if not clean.empty:
                    _insert_ods(cur, clean, batch_id)
                cur.execute(
                    """
                    UPDATE stg.batch
                    SET rejected_count = %s, transformed_at = NOW()
                    WHERE batch_id = %s
                    """,
                    (int(len(rejected)), batch_id),
                )
                after = _counts(cur)
    finally:
        conn.close()

    return {
        "batch_id": batch_id,
        "raw_rows": int(len(raw)),
        "clean_rows": int(len(clean)),
        "rejected_rows": int(len(rejected)),
        "before": before,
        "after": after,
    }


def _assert_quality(cur, table: str) -> dict:
    relation = QUALITY_TABLES.get(table)
    if relation is None:
        raise ValueError(f"Проверка не разрешена для таблицы {table}")

    cur.execute(
        f"""
        SELECT product_id, purchased_at, COUNT(*)
        FROM {relation}
        GROUP BY product_id, purchased_at
        HAVING COUNT(*) > 1
        """
    )
    duplicates = cur.fetchall()
    cur.execute(
        f"""
        SELECT COUNT(*)
        FROM {relation}
        WHERE product_id IS NULL
           OR quantity IS NULL
           OR amount IS NULL
           OR purchased_at IS NULL
        """
    )
    null_rows = int(cur.fetchone()[0])
    cur.execute(f"SELECT COUNT(*) FROM {relation}")
    rows = int(cur.fetchone()[0])
    if duplicates or null_rows:
        raise QualityError(
            "Проверка качества не пройдена для "
            f"{relation}: дублей ключа (product_id, purchased_at) — {len(duplicates)}, "
            "строк с NULL в product_id, quantity, amount или purchased_at — "
            f"{null_rows}"
        )
    return {
        "table": relation,
        "rows": rows,
        "duplicate_keys": 0,
        "null_rows": 0,
    }


def run_quality_checks(table: str = "ods.purchase") -> dict:
    """unique (product_id, purchased_at) и not_null обязательных полей."""
    conn = connect()
    try:
        with conn.cursor() as cur:
            result = _assert_quality(cur, table)
        conn.commit()
    finally:
        conn.close()
    return result


def demonstrate_quality_failure() -> None:
    """Намеренное нарушение на временной таблице. В ods ничего не пишется."""
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TEMP TABLE purchase_probe (
                    product_id INTEGER,
                    quantity INTEGER,
                    amount NUMERIC,
                    purchased_at TIMESTAMP
                )
                """
            )
            cur.execute(
                """
                INSERT INTO purchase_probe (product_id, quantity, amount, purchased_at)
                VALUES
                    (1, 1, 1.00, '2026-01-01 10:00:00'),
                    (1, 2, 2.00, '2026-01-01 10:00:00'),
                    (2, 1, 1.00, NULL)
                """
            )
            _assert_quality(cur, "purchase_probe")
        conn.commit()
    finally:
        conn.close()


def read_layers() -> dict[str, pd.DataFrame]:
    conn = connect()
    try:
        with conn.cursor() as cur:
            tables = {}
            for name, query in LAYER_QUERIES.items():
                cur.execute(query)
                tables[name] = pd.DataFrame(
                    cur.fetchall(),
                    columns=[desc[0] for desc in cur.description],
                )
    finally:
        conn.close()
    return tables


def layer_counts() -> dict[str, int]:
    conn = connect()
    try:
        with conn.cursor() as cur:
            return _counts(cur)
    finally:
        conn.close()


def run_batch(batch_id: str) -> dict:
    extracted = extract_batch(batch_id)
    transformed = transform_batch(batch_id)
    quality = run_quality_checks()
    return {"extract": extracted, "transform": transformed, "quality": quality}


def format_report(result: dict) -> str:
    transformed = result["transform"]
    quality = result["quality"]
    lines = [
        f"пакет: {transformed['batch_id']}",
        (
            "stg строки пакета: "
            f"{transformed['raw_rows']}, очищено: {transformed['clean_rows']}, "
            f"в карантине: {transformed['rejected_rows']}"
        ),
        (
            "quality: "
            f"{quality['table']} строк {quality['rows']}, "
            f"дублей {quality['duplicate_keys']}, NULL {quality['null_rows']}"
        ),
    ]
    for name in ("purchase_raw", "reject", "store", "product", "purchase"):
        before = transformed["before"][name]
        after = transformed["after"][name]
        lines.append(f"{name}: {after} (было {before}, дельта {after - before})")
    return "\n".join(lines)
