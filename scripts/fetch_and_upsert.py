import os
import time
from datetime import datetime
from typing import Dict, List, Tuple

import requests
import psycopg2
from psycopg2.extras import execute_values

API_KEY = os.environ.get("ALPHAVANTAGE_API_KEY", "demo")
SYMBOLS = [s.strip().upper() for s in os.environ.get("SYMBOLS", "AAPL").split(",") if s.strip()]

PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_PORT = int(os.environ.get("POSTGRES_PORT", "5432"))
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "postgres")
PG_DB = os.environ.get("STOCKS_DB", "airflow")
PG_SCHEMA = os.environ.get("STOCKS_SCHEMA", "public")
PG_TABLE = os.environ.get("STOCKS_TABLE", "stock_prices")

ALPHA_URL = "https://www.alphavantage.co/query"

def fetch_symbol(symbol: str) -> Dict:
    params = {
        "function": "TIME_SERIES_DAILY_ADJUSTED",
        "symbol": symbol,
        "apikey": API_KEY,
        "outputsize": "compact"
    }
    for attempt in range(5):
        try:
            resp = requests.get(ALPHA_URL, params=params, timeout=30)
            resp.raise_for_status()
            data = resp.json()
            if "Time Series (Daily)" not in data:
                msg = data.get("Note") or data.get("Error Message") or str(data)[:200]
                raise RuntimeError(f"API missing timeseries for {symbol}: {msg}")
            return data
        except Exception as e:
            wait = 2 ** attempt
            print(f"[WARN] Fetch {symbol} failed (attempt {attempt+1}/5): {e}. Retrying in {wait}s...")
            time.sleep(wait)
    raise RuntimeError(f"Failed to fetch {symbol} after retries.")

def parse_timeseries(symbol: str, payload: Dict) -> List[Tuple]:
    series = payload.get("Time Series (Daily)", {})
    rows = []
    for ds, rec in series.items():
        try:
            ts = datetime.strptime(ds, "%Y-%m-%d")
        except Exception:
            continue
        rows.append((
            symbol,
            ts,
            float(rec.get("1. open", 0.0)),
            float(rec.get("2. high", 0.0)),
            float(rec.get("3. low", 0.0)),
            float(rec.get("4. close", 0.0)),
            float(rec.get("5. adjusted close", rec.get("4. close", 0.0))),
            int(float(rec.get("6. volume", 0))),
        ))
    rows.sort(key=lambda r: r[1])
    return rows

def upsert_rows(rows: List[Tuple]):
    if not rows:
        print("[INFO] No rows to upsert."); return
    ddl = f"""CREATE TABLE IF NOT EXISTS {PG_SCHEMA}.{PG_TABLE} (
        symbol TEXT NOT NULL,
        ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
        open NUMERIC,
        high NUMERIC,
        low NUMERIC,
        close NUMERIC,
        adjusted_close NUMERIC,
        volume BIGINT,
        PRIMARY KEY(symbol, ts)
    );"""
    dml = f"""INSERT INTO {PG_SCHEMA}.{PG_TABLE}
        (symbol, ts, open, high, low, close, adjusted_close, volume)
        VALUES %s
        ON CONFLICT (symbol, ts) DO UPDATE SET
            open=EXCLUDED.open,
            high=EXCLUDED.high,
            low=EXCLUDED.low,
            close=EXCLUDED.close,
            adjusted_close=EXCLUDED.adjusted_close,
            volume=EXCLUDED.volume;"""
    conn = None
    for attempt in range(5):
        try:
            conn = psycopg2.connect(
                host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD, dbname=PG_DB
            )
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute(ddl)
                execute_values(cur, dml, rows, page_size=1000)
            conn.commit()
            print(f"[INFO] Upserted {len(rows)} rows into {PG_SCHEMA}.{PG_TABLE}")
            return
        except Exception as e:
            if conn: conn.rollback()
            wait = 2 ** attempt
            print(f"[WARN] Upsert failed (attempt {attempt+1}/5): {e}. Retrying in {wait}s...")
            time.sleep(wait)
        finally:
            if conn: conn.close()
    raise RuntimeError("Database upsert failed after retries.")

def run():
    all_rows = []
    for i, symbol in enumerate(SYMBOLS):
        try:
            data = fetch_symbol(symbol)
            rows = parse_timeseries(symbol, data)
            print(f"[INFO] Parsed {len(rows)} rows for {symbol}")
            all_rows.extend(rows)
            if i < len(SYMBOLS) - 1:
                time.sleep(12)  # alpha vantage free rate limits
        except Exception as e:
            print(f"[ERROR] Skipping symbol {symbol}: {e}")
            continue
    upsert_rows(all_rows)
    return {"symbols": SYMBOLS, "rows": len(all_rows)}

if __name__ == "__main__":
    print(run())
