# BigDataSpark — готовая ЛР №2

Проект поднимает:
- PostgreSQL с raw-таблицей `mock_data` и 10 CSV
- Spark для ETL
- ClickHouse с 6 витринами
- Cassandra с 6 витринами

## Что внутри
- `docker-compose.yml` — инфраструктура
- `sql/init/postgres` — создание raw-таблицы и загрузка CSV
- `sql/init/clickhouse` — создание таблиц витрин
- `spark_jobs/01_build_star_schema.py` — raw -> star schema в PostgreSQL
- `spark_jobs/02_build_reports_clickhouse.py` — star -> ClickHouse
- `spark_jobs/03_build_reports_cassandra.py` — star -> Cassandra
- `scripts/run_all.sh` — запуск всех Spark job

## Важно перед стартом
Если у тебя уже запущен другой PostgreSQL-контейнер на `5432`, он не помешает: в этом проекте PostgreSQL опубликован на хост как `5433:5432`.

## Запуск
Открой терминал в папке проекта и выполни:

```bash
docker compose down -v
docker compose up -d --build
```

Подожди, пока контейнеры станут `Up` и у `bigdata_cassandra` появится статус `healthy`:

```bash
docker ps -a
```

Потом запусти весь ETL:

```bash
docker exec -it bigdata_spark bash /opt/app/scripts/run_all.sh
```

Ожидаемый порядок:
1. `Run 1: star schema`
2. `Run 2: ClickHouse reports`
3. `Run 3: Cassandra reports`
4. `All jobs finished successfully.`

## Проверка результата

### PostgreSQL
```bash
docker exec -it bigdata_postgres psql -U postgres -d labdb
```

```sql
SELECT COUNT(*) FROM mock_data;
SELECT COUNT(*) FROM dim_customer;
SELECT COUNT(*) FROM dim_product;
SELECT COUNT(*) FROM fact_sales;
```

### ClickHouse
```bash
docker exec -it bigdata_clickhouse clickhouse-client
```

```sql
SHOW TABLES FROM reports;
SELECT * FROM reports.product_sales_report LIMIT 5;
SELECT * FROM reports.customer_sales_report LIMIT 5;
```

### Cassandra
```bash
docker exec -it bigdata_cassandra cqlsh
```

```sql
USE reports;
DESCRIBE TABLES;
SELECT * FROM product_sales_report LIMIT 5;
SELECT * FROM customer_sales_report LIMIT 5;
```

## Что сдавать
В GitHub загружаешь весь проект целиком:
- `docker-compose.yml`
- папки `data`, `sql`, `spark`, `spark_jobs`, `scripts`, `docs`
- `README.md`

Лаборанту обычно отправляют:
- ссылку на GitHub-репозиторий
- при необходимости скрин `docker ps -a`
- скрины проверочных запросов из PostgreSQL / ClickHouse / Cassandra

## Если снова что-то не стартует
1. Проверить контейнеры:
```bash
docker ps -a
```
2. Логи PostgreSQL:
```bash
docker logs bigdata_postgres
```
3. Логи Spark:
```bash
docker logs bigdata_spark
```


## Важно при первом перезапуске после исправления ClickHouse
Если ты раньше уже поднимала проект без пользователя ClickHouse, сначала полностью удали тома:

```bash
docker compose down -v
```

Потом подними заново:

```bash
docker compose up -d --build
```
