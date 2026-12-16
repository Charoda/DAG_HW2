"""Иллюстрация слоёв ДЗ2: MinIO → stg → ods и DAG shop_etl."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from src.etl import (
    SAMPLE_BATCHES,
    check_postgres,
    check_s3,
    layer_counts,
    read_layers,
    run_batch,
    run_quality_checks,
)

st.set_page_config(page_title="Слои покупок", page_icon="▣", layout="wide")
st.markdown(
    """
    <style>
        .block-container {padding-top: 1.2rem; max-width: 1180px;}
        div[data-testid="stMetricValue"] {font-variant-numeric: tabular-nums;}
        .flow {display: flex; gap: 0.6rem; align-items: stretch; flex-wrap: wrap;}
        .card {
            flex: 1 1 180px;
            background: #fffdf8;
            border: 1px solid #e4ddd2;
            border-radius: 14px;
            padding: 0.85rem 0.95rem 0.75rem;
        }
        .card h3 {margin: 0 0 0.2rem; font-size: 1rem;}
        .card p {margin: 0; color: #5c564e; font-size: 0.86rem; line-height: 1.35;}
        .arrow {
            align-self: center;
            color: #0f6e56;
            font-weight: 700;
            letter-spacing: 0.02em;
        }
        .badge {
            display: inline-block;
            margin-top: 0.45rem;
            padding: 0.12rem 0.45rem;
            border-radius: 999px;
            font-size: 0.75rem;
            background: #e7f5f0;
            color: #0f6e56;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


def short_error(exc: BaseException) -> str:
    text = f"{type(exc).__name__}: {exc}"
    return text if len(text) <= 400 else text[:400] + "…"


def show_frame(frame: pd.DataFrame) -> None:
    if frame.empty:
        st.caption("Пока пусто.")
        return
    st.dataframe(frame, width="stretch", hide_index=True)


st.title("Слои покупок")
st.caption(
    "Инкремент по пакету. Оркестратор — DAG `shop_etl`: extract → transform → quality_checks. "
    "Интерфейс Airflow: http://127.0.0.1:8080"
)

s3_ok, s3_text = check_s3()
pg_ok, pg_text = check_postgres()

with st.sidebar:
    st.header("Стенд")
    st.write("MinIO: " + ("отвечает" if s3_ok else s3_text))
    st.write("PostgreSQL: " + (pg_text if pg_ok else pg_text))
    batch_id = st.selectbox("Пакет", SAMPLE_BATCHES)
    st.caption("Кнопка вызывает те же функции, что и задачи DAG. Для сдачи пакет запускают в Airflow.")
    if st.button("Прогнать пакет локально", type="primary", disabled=not (s3_ok and pg_ok)):
        try:
            result = run_batch(batch_id)
            st.session_state["last_ok"] = result
            st.session_state.pop("last_error", None)
        except Exception as exc:
            st.session_state["last_error"] = short_error(exc)
            st.session_state.pop("last_ok", None)

if "last_error" in st.session_state:
    st.error(st.session_state["last_error"])
elif "last_ok" in st.session_state:
    done = st.session_state["last_ok"]["transform"]
    st.success(
        f"Пакет {done['batch_id']}: в stg {done['raw_rows']}, "
        f"очищено {done['clean_rows']}, в карантине {done['rejected_rows']}. "
        f"Покупок в ods стало {done['after']['purchase']} "
        f"(дельта {done['after']['purchase'] - done['before']['purchase']})."
    )

counts = None
layers = None
db_error = None
quality_text = "База ещё не прочитана"
quality_ok = False
if pg_ok:
    try:
        counts = layer_counts()
        layers = read_layers()
    except Exception as exc:
        db_error = short_error(exc)
    else:
        if counts["purchase"] == 0:
            quality_text = "Покупок в ods ещё нет"
        else:
            try:
                quality = run_quality_checks()
                quality_ok = True
                quality_text = (
                    f"unique и not_null пройдены, строк {quality['rows']}"
                )
            except Exception as exc:
                quality_text = short_error(exc)

st.markdown(
    f"""
    <div class="flow">
      <div class="card">
        <h3>MinIO</h3>
        <p>Фиксированные пакеты <code>raw/batches/{{batch_id}}.csv</code>.</p>
        <span class="badge">источник</span>
      </div>
      <div class="arrow">extract →</div>
      <div class="card">
        <h3>stg</h3>
        <p>Сырой текст пакета и карантин. Прогресс — <code>stg.batch</code>.</p>
        <span class="badge">как пришло</span>
      </div>
      <div class="arrow">transform →</div>
      <div class="card">
        <h3>ods</h3>
        <p>Магазин, товар и покупка. Ключ покупки не перезаписывается.</p>
        <span class="badge">типы и ключи</span>
      </div>
      <div class="arrow">quality →</div>
      <div class="card">
        <h3>Проверки</h3>
        <p>Уникальность <code>(product_id, purchased_at)</code> и not_null.</p>
        <span class="badge">{"пройдено" if quality_ok else "нет данных"}</span>
      </div>
    </div>
    """,
    unsafe_allow_html=True,
)
st.caption("На стрелках — задачи DAG shop_etl. Повтор того же batch_id не добавляет покупку.")

if db_error:
    st.warning(db_error)
elif counts is not None:
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Пакеты", counts["batch"])
    c2.metric("Сырые строки", counts["purchase_raw"])
    c3.metric("Карантин", counts["reject"])
    c4.metric("Покупки ods", counts["purchase"])
    c5.metric("Магазины / товары", f"{counts['store']} / {counts['product']}")
    st.info(quality_text)

if layers is not None:
    progress, raw_tab, reject_tab, store_tab, product_tab, purchase_tab = st.tabs(
        ["Прогресс", "stg.purchase_raw", "Карантин", "ods.store", "ods.product", "ods.purchase"]
    )
    with progress:
        show_frame(layers["batch"])
    with raw_tab:
        show_frame(layers["purchase_raw"])
    with reject_tab:
        show_frame(layers["reject"])
    with store_tab:
        show_frame(layers["store"])
    with product_tab:
        show_frame(layers["product"])
    with purchase_tab:
        show_frame(layers["purchase"])

st.caption("Связь с ДЗ1: тот же источник MinIO и те же правила очистки, но слои stg/ods и запуск из Airflow.")
