"""Локальный запуск того же переноса, который вызывает DAG shop_etl.

Airflow остаётся оркестратором сдачи. Эта команда нужна для отладки
и кнопки в Streamlit: python pipeline.py batch_2026-01-01
"""

from __future__ import annotations

import sys

from src.etl import format_report, run_batch

__all__ = ["format_report", "run_batch"]


def main() -> None:
    batch_id = sys.argv[1] if len(sys.argv) > 1 else "batch_2026-01-01"
    print(format_report(run_batch(batch_id)))


if __name__ == "__main__":
    main()
