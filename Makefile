# ДЗ2: Postgres, MinIO, Airflow и иллюстрация слоёв в Streamlit.
ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
COMPOSE := docker compose --project-directory $(ROOT) -f $(ROOT)/docker-compose.yml
BATCH ?= batch_2026-01-01

.DEFAULT_GOAL := help
.PHONY: help up down reset ps logs install seed etl app airflow-batch quality-fail report start

help:
	@printf '%s\n' \
		'make start          поднять стенд, зависимости и залить пакеты' \
		'make up             Postgres, MinIO и Airflow' \
		'make down           остановить контейнеры, тома сохранить' \
		'make reset          остановить и удалить тома этого проекта' \
		'make ps             статус контейнеров' \
		'make logs           логи сервисов' \
		'make install        Python-зависимости на хосте' \
		'make seed           положить sample_data/batch_*.csv в MinIO' \
		'make etl            локальный прогон BATCH=$(BATCH)' \
		'make airflow-batch  запустить DAG shop_etl для BATCH=$(BATCH)' \
		'make quality-fail   DAG с намеренным нарушением качества' \
		'make report         числа строк и уникальность ключа' \
		'make app            Streamlit на http://127.0.0.1:8502'

up:
	mkdir -p $(ROOT)/logs
	chmod 775 $(ROOT)/logs
	$(COMPOSE) up -d --build
	@ok=0; \
	for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36; do \
	  if curl -sf http://127.0.0.1:8080/health >/dev/null; then ok=1; break; fi; \
	  sleep 5; \
	done; \
	if [ "$$ok" != 1 ]; then echo "Airflow не ответил на :8080/health"; $(COMPOSE) ps; exit 1; fi

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

install:
	cd $(ROOT) && uv sync

seed:
	cd $(ROOT) && uv run python scripts/seed_s3.py

etl:
	cd $(ROOT) && uv run python pipeline.py $(BATCH)

app:
	cd $(ROOT) && uv run python -m streamlit run app.py

airflow-batch:
	$(COMPOSE) exec -T airflow-scheduler airflow dags unpause shop_etl
	$(COMPOSE) exec -T airflow-scheduler airflow dags trigger shop_etl \
		--run-id manual_$(BATCH)_$$(date +%s) \
		--conf '{"batch_id":"$(BATCH)"}'

quality-fail:
	$(COMPOSE) exec -T airflow-scheduler airflow dags unpause shop_quality_violation
	$(COMPOSE) exec -T airflow-scheduler airflow dags trigger shop_quality_violation \
		--run-id quality_violation_$$(date +%s)

report:
	$(COMPOSE) exec -T postgres \
		psql -U shop -d shopdb -f - < $(ROOT)/sql/report.sql

start: up install seed
	@printf '%s\n' \
		'Airflow:   http://127.0.0.1:8080  (admin / admin)' \
		'MinIO:     http://127.0.0.1:9001' \
		'Streamlit: make app  →  http://127.0.0.1:8502' \
		'Пакет:     make airflow-batch BATCH=batch_2026-01-01'
