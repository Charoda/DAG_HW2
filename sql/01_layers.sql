-- Два слоя одной базы shopdb.
-- stg: сырой пакет CSV как текст и карантин. ods: типизированные сущности.
-- Инкремент: один batch_id за запуск. Повтор пакета не добавляет строки ODS
-- (ON CONFLICT DO NOTHING). Первая версия ключа остаётся.

CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE stg.batch (
    batch_id        TEXT PRIMARY KEY,
    source_key      TEXT NOT NULL,
    loaded_at       TIMESTAMPTZ,
    row_count       INTEGER,
    rejected_count  INTEGER,
    transformed_at  TIMESTAMPTZ
);

-- Гранулярность: одна строка файла. Ключ строки внутри пакета — line_no.
CREATE TABLE stg.purchase_raw (
    batch_id      TEXT NOT NULL REFERENCES stg.batch (batch_id),
    line_no       INTEGER NOT NULL,
    store_name    TEXT,
    address       TEXT,
    product_name  TEXT,
    price         TEXT,
    quantity      TEXT,
    amount        TEXT,
    purchased_at  TEXT,
    PRIMARY KEY (batch_id, line_no)
);

-- Карантин: строки пакета, которые не прошли правила очистки.
CREATE TABLE stg.reject (
    batch_id      TEXT NOT NULL REFERENCES stg.batch (batch_id),
    line_no       INTEGER NOT NULL,
    store_name    TEXT,
    address       TEXT,
    product_name  TEXT,
    price         TEXT,
    quantity      TEXT,
    amount        TEXT,
    purchased_at  TEXT,
    reason        TEXT NOT NULL,
    PRIMARY KEY (batch_id, line_no)
);

CREATE TABLE ods.store (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    address     TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_store_name UNIQUE (name)
);

CREATE TABLE ods.product (
    id          SERIAL PRIMARY KEY,
    store_id    INTEGER NOT NULL REFERENCES ods.store (id),
    name        VARCHAR(255) NOT NULL,
    price       NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_product_store_name UNIQUE (store_id, name)
);

-- Гранулярность: одна покупка. Естественный ключ — товар и время.
-- batch_id хранит пакет, который первым принёс эту покупку.
CREATE TABLE ods.purchase (
    id            SERIAL PRIMARY KEY,
    product_id    INTEGER NOT NULL REFERENCES ods.product (id),
    quantity      INTEGER NOT NULL CHECK (quantity > 0),
    amount        NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
    purchased_at  TIMESTAMP NOT NULL,
    batch_id      TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_purchase_product_time UNIQUE (product_id, purchased_at)
);

CREATE INDEX idx_product_store ON ods.product (store_id);
CREATE INDEX idx_purchase_product ON ods.purchase (product_id);
CREATE INDEX idx_purchase_time ON ods.purchase (purchased_at);
CREATE INDEX idx_purchase_batch ON ods.purchase (batch_id);
