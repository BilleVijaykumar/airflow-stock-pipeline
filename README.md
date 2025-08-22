# Dockerized Airflow Pipeline: Stock Market → PostgreSQL

A Docker Compose stack using **Airflow 2** to fetch stock prices from **Alpha Vantage** on a schedule, parse JSON, and **upsert** into PostgreSQL.
Works with the Alpha Vantage **demo** key by default.

## Quickstart
```bash
cp .env.example .env               # edit API key & symbols
docker compose up -d --build
# Airflow: http://localhost:8080  (user: airflow / pass: airflow)
```
Trigger via UI or:
```bash
docker compose exec airflow-webserver airflow dags trigger stock_pipeline
```

Tear down:
```bash
docker compose down -v
```
