CREATE TABLE IF NOT EXISTS public.stock_prices (
  symbol TEXT NOT NULL,
  ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
  open NUMERIC,
  high NUMERIC,
  low NUMERIC,
  close NUMERIC,
  adjusted_close NUMERIC,
  volume BIGINT,
  PRIMARY KEY(symbol, ts)
);
