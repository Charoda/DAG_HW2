# ДЗ2. Слои stg/ods и оркестрация в Apache Airflow

Пайплайн покупок из ДЗ1 разложен на задачи Airflow, два слоя в PostgreSQL и инкремент по пакету `batch_id`. Витрины, SCD2 и dbt не делались: это дополнительная часть задания, она вне этой сдачи.

Предыдущее решение: [ETL_HW1](https://github.com/Charoda/ETL_HW1.git). Оттуда сохранены источник (CSV в MinIO), правила очистки и загрузка `INSERT ... ON CONFLICT DO NOTHING`. Изменилось устройство: один файл `raw/sample.csv` в таблицы `public` заменён пакетами `raw/batches/{batch_id}.csv`, слоями `stg` и `ods` и DAG `shop_etl`.

## Источник

Фиксированные файлы лежат в `sample_data/` и заливаются в бакет `shop-data`:

| batch_id | Объект |
|---|---|
| `batch_2026-01-01` | `s3://shop-data/raw/batches/batch_2026-01-01.csv` |
| `batch_2026-01-02` | `s3://shop-data/raw/batches/batch_2026-01-02.csv` |

Колонки CSV, все как текст до очистки: `store_name`, `address`, `product_name`, `price`, `quantity`, `amount`, `purchased_at`. Поле `amount` из файла не используется: сумма считается как `price * quantity`.

Гранулярность источника — одна строка файла, одна попытка описать покупку.

## Слои

Оба слоя — схемы одной базы `shopdb`. Витрины нет.

```mermaid
flowchart LR
  minio["MinIO raw/batches/batch_id.csv"] --> extract
  extract --> stg["stg.batch + stg.purchase_raw"]
  stg --> transform
  transform --> reject["stg.reject"]
  transform --> ods["ods.store, ods.product, ods.purchase"]
  ods --> quality["unique + not_null"]
```

Задачи DAG `shop_etl` стоят на стрелках: `extract` → `transform` → `quality_checks`. У основного DAG одна повторная попытка с паузой 30 секунд. У демонстрации нарушения попыток нет.

### stg — как пришло

Назначение: сохранить выбранный пакет и отметить, что он уже обработан.

| Таблица | Гранулярность | Ключ | Что хранится |
|---|---|---|---|
| `stg.batch` | один пакет | `batch_id` | ключ объекта, число строк, число отбракованных, время загрузки и трансформации |
| `stg.purchase_raw` | одна строка файла | `(batch_id, line_no)` | все поля CSV текстом, включая плохие строки |
| `stg.reject` | одна отбракованная строка пакета | `(batch_id, line_no)` | исходный текст и причина |

Обновление stg: повтор того же `batch_id` заново записывает только его сырые строки. Другие пакеты не трогаются. Карантин пакета перед трансформацией очищается и заполняется заново, поэтому повтор не копит причины.

### ods — типы и ключи

Назначение: магазины, товары и покупки, пригодные для следующих витрин.

| Таблица | Гранулярность | Ключ | Поля |
|---|---|---|---|
| `ods.store` | магазин | `name` | `address`, `created_at` |
| `ods.product` | товар в магазине | `(store_id, name)` | `price NUMERIC >= 0` |
| `ods.purchase` | одна покупка | `(product_id, purchased_at)` | `quantity > 0`, `amount >= 0`, `batch_id` пакета, который принёс строку первым |

Обновление ods: только вставка нового ключа. Повтор ключа молча пропускается (`ON CONFLICT DO NOTHING`). Первая версия остаётся, в том числе цена товара и `batch_id` покупки.

## Инкремент

Инкремент сделан на границе пакета, а не полной перезаписью истории.

- Ключ покупки: магазин + товар + `purchased_at`, в ods это `(product_id, purchased_at)`.
- Граница отбора: параметр `batch_id`. Читается один объект `raw/batches/{batch_id}.csv`, остальные объекты не сканируются.
- Прогресс: строка в `stg.batch`.
- Применение: новые ключи дописываются в ods. Повтор пакета или повтор ключа не добавляет строку.

Обновления, опоздания и удаления:

- Выгрузка — журнал событий. Исправлений уже записанной покупки в ней нет, поэтому ключ не обновляется: остаётся первая версия.
- Опоздавшая запись — новый ключ в более позднем пакете. В `batch_2026-01-02` покупка Store A / Bread на `2026-01-01 18:00:00` пришла после пакета за 1 января и была вставлена.
- Удалений в источнике нет, строки ods не удаляются.

## Запуск

Нужны Docker и `uv`. Порт Postgres на хосте — `5433`, потому что `5432` часто занят. Внутри сети Compose база доступна как `postgres:5432`.

```bash
cp .env.example .env
# свой Fernet-ключ, если не оставляете учебный из примера:
# python -c "import os,base64; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
# AIRFLOW_UID должен совпадать с id -u
make start
```

`make start` поднимает Postgres, MinIO и Airflow, ставит зависимости хоста и заливает оба CSV. Интерфейсы:

- Airflow: http://127.0.0.1:8080 , пользователь `admin`, пароль из `.env` (`admin` в примере)
- MinIO: http://127.0.0.1:9001
- Streamlit: `make app` → http://127.0.0.1:8502

Секреты только в `.env`. В git есть `.env.example` с учебными значениями стенда. Подключение к базе внутри Airflow задано переменными окружения и Connection `shop_postgres` (`AIRFLOW_CONN_SHOP_POSTGRES`).

Остановить контейнеры, не удаляя данные: `make down`. Удалить тома этого проекта: `make reset`.

### Пакеты через DAG

Пустая база, затем три запуска. Идентификатор входа — `batch_id` в conf.

```bash
make airflow-batch BATCH=batch_2026-01-01
make airflow-batch BATCH=batch_2026-01-02
make airflow-batch BATCH=batch_2026-01-01
make report
```

`make etl BATCH=...` вызывает те же функции без Airflow и нужен только для отладки. `make airflow-batch` каждый раз создаёт новый run id. Цифры ниже сняты с запусков DAG на пустой базе, run id указаны в таблице.

Прочитанные слои:

```bash
make report
docker compose exec -T postgres psql -U shop -d shopdb -c "SELECT * FROM stg.batch ORDER BY 1;"
docker compose exec -T postgres psql -U shop -d shopdb -c "SELECT * FROM stg.purchase_raw ORDER BY 1, 2;"
docker compose exec -T postgres psql -U shop -d shopdb -c "SELECT * FROM stg.reject ORDER BY 1, 2;"
docker compose exec -T postgres psql -U shop -d shopdb -c "SELECT * FROM ods.store ORDER BY 1;"
docker compose exec -T postgres psql -U shop -d shopdb -c "SELECT * FROM ods.product ORDER BY 1;"
docker compose exec -T postgres psql -U shop -d shopdb -c "SELECT * FROM ods.purchase ORDER BY 1;"
```

## Прогоны

Снимки `make report` после реальных run_id. Дублей ключа `(product_id, purchased_at)` нет: проверочный запрос с `HAVING COUNT(*) > 1` вернул 0 строк. `purchases` совпадает с `unique_keys`.

| Запуск | run_id | conf | stg.batch | raw | reject | store | product | purchase | unique_keys |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| первый пакет | `batch1_first` | `batch_2026-01-01` | 1 | 2 | 0 | 1 | 2 | 2 | 2 |
| второй пакет | `batch2_first` | `batch_2026-01-02` | 2 | 6 | 1 | 2 | 3 | 5 | 5 |
| повтор первого | `batch1_rerun` | `batch_2026-01-01` | 2 | 6 | 1 | 2 | 3 | 5 | 5 |

Повтор `batch_2026-01-01` завершился `success`. В логе `transform` дельта сырых строк, карантина, магазинов, товаров и покупок равна 0. Покупок не стало 7.

Задачи каждого успешного запуска: `extract`, `transform`, `quality_checks`, все в `success`. Логи: `evidence/task_logs/`. Состояния: `evidence/states_*.txt`. SQL: `evidence/run1_batch_2026-01-01.txt`, `evidence/run2_batch_2026-01-02.txt`, `evidence/rerun_batch_2026-01-01.txt`.

Содержимое ods после трёх запусков (`evidence/ods_purchase.txt`):

| Магазин | Товар | qty | amount | purchased_at | пакет |
|---|---|---:|---:|---|---|
| Store A | Milk | 2 | 3.00 | 2026-01-01 10:00 | batch_2026-01-01 |
| Store A | Bread | 1 | 2.00 | 2026-01-01 11:00 | batch_2026-01-01 |
| Store A | Bread | 2 | 4.00 | 2026-01-01 18:00 | batch_2026-01-02, опоздание |
| Store B | Milk | 3 | 4.50 | 2026-01-02 09:00 | batch_2026-01-02 |
| Store A | Milk | 1 | 1.50 | 2026-01-02 12:00 | batch_2026-01-02 |

## Проверки качества

В задаче `quality_checks` DAG `shop_etl` две проверки таблицы `ods.purchase`:

1. `unique` ключа `(product_id, purchased_at)`.
2. `not_null` полей `product_id`, `quantity`, `amount`, `purchased_at`.

Нарушение роняет задачу, а не пишется только в лог. После второго пакета проверка прошла: `quality batch_2026-01-02: ods.purchase строк 5, дублей 0, NULL 0`.

Карантин — `stg.reject`. Туда попадает строка, если пустое имя, цена не число или меньше нуля, количество не целое или не больше нуля, дата не разбирается, либо та же покупка повторилась внутри пакета. После `batch_2026-01-02` в карантине одна строка, Store B / Bread: отрицательная цена, количество 0 и дата `not-a-date`. Файл: `evidence/stg_reject.txt`.

Намеренное нарушение не пишется в ods: ограничения таблицы не дали бы вставить дубль и NULL. Отдельный DAG `shop_quality_violation` (retries = 0) создаёт временную `purchase_probe` с повторным ключом и NULL в `purchased_at` и вызывает те же проверки. Запуск:

```bash
make quality-fail
```

Проверенный run_id `quality_violation_demo`: задача `quality_checks` в состоянии `failed`. Текст: дублей ключа — 1, строк с NULL — 1. Лог: `evidence/task_logs/dag_id=shop_quality_violation/.../attempt=1.log`. Числа ods после этого запуска не изменились.

## Иллюстрация

`make app` показывает ту же схему: MinIO → stg → ods → проверки, прогресс пакетов, карантин и таблицы. Кнопка «Прогнать пакет локально» вызывает те же три шага, что DAG. Для сдачи пакеты запускаются в Airflow.

## Что не входит в сдачу

Дополнительная часть задания не сделана: нет SCD2 и нет dbt.
