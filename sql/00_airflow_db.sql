-- Метаданные Airflow живут в отдельной базе того же сервера PostgreSQL.
-- Скрипт выполняется один раз при первом создании тома, от имени пользователя shop.
CREATE DATABASE airflow OWNER shop;
