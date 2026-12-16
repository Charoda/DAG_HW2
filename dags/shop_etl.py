"""DAG shop_etl: один новый или повторный пакет, три отдельные задачи."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


def _project_root() -> Path:
    candidates = (
        Path("/opt/airflow/project"),
        Path(__file__).resolve().parents[1],
    )
    for candidate in candidates:
        if (candidate / "src" / "etl.py").exists():
            return candidate
    return candidates[-1]


sys.path.insert(0, str(_project_root()))

from src.etl import (  # noqa: E402
    demonstrate_quality_failure,
    extract_batch,
    run_quality_checks,
    transform_batch,
    validate_batch_id,
)


def current_batch_id() -> str:
    context = get_current_context()
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run and dag_run.conf else {}
    raw = conf.get("batch_id") or context["params"].get("batch_id")
    return validate_batch_id(str(raw))


@dag(
    dag_id="shop_etl",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"batch_id": "batch_2026-01-01"},
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["hw2", "shop"],
    doc_md="""
## Инкремент по batch_id

Граница отбора — один объект `s3://shop-data/raw/batches/{batch_id}.csv`.
Прогресс хранится в `stg.batch`. Задачи идут по очереди:

1. `extract` пишет сырой пакет в `stg`.
2. `transform` типизирует его в `ods` и складывает брак в `stg.reject`.
3. `quality_checks` проверяет уникальность и обязательные поля `ods.purchase`.

Повтор того же `batch_id` обязан закончиться success и не увеличить число покупок.
""",
)
def shop_etl():
    @task(task_id="extract")
    def extract() -> str:
        batch_id = current_batch_id()
        summary = extract_batch(batch_id)
        print(
            f"extract {summary['source_key']}: строк {summary['rows']}, "
            f"в stg до замены было {summary['previous_rows']}"
        )
        return batch_id

    @task(task_id="transform")
    def transform(batch_id: str) -> str:
        summary = transform_batch(batch_id)
        print(
            f"transform {batch_id}: сырых {summary['raw_rows']}, "
            f"очищено {summary['clean_rows']}, карантин {summary['rejected_rows']}"
        )
        for name in ("purchase_raw", "reject", "store", "product", "purchase"):
            before = summary["before"][name]
            after = summary["after"][name]
            print(f"  {name}: {after} (было {before}, дельта {after - before})")
        return batch_id

    @task(task_id="quality_checks")
    def quality_checks(batch_id: str) -> str:
        result = run_quality_checks("ods.purchase")
        print(
            f"quality {batch_id}: {result['table']} строк {result['rows']}, "
            f"дублей {result['duplicate_keys']}, NULL {result['null_rows']}"
        )
        return batch_id

    quality_checks(transform(extract()))


shop_etl()


@dag(
    dag_id="shop_quality_violation",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["hw2", "quality"],
    doc_md="""
Намеренное нарушение unique и not_null на временной таблице `purchase_probe`.
Задача должна перейти в failed. Таблицы `ods` этот DAG не меняет.
""",
)
def shop_quality_violation():
    @task(task_id="quality_checks")
    def quality_checks() -> None:
        demonstrate_quality_failure()

    quality_checks()


shop_quality_violation()
