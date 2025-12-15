from clickhouse_driver import Client
import os

CH_HOST     = os.getenv("CH_HOST", "localhost")
CH_PORT     = int(os.getenv("CH_PORT", "9001"))  
CH_USER     = os.getenv("CH_USER", "default")
CH_PASSWORD = os.getenv("CH_PASSWORD", "")
CH_DATABASE = os.getenv("CH_DATABASE", "gps")
CH_TABLE    = os.getenv("CH_TABLE", "trips")

DDL = f"""
CREATE TABLE IF NOT EXISTS {CH_DATABASE}.{CH_TABLE} (
  event_key String,
  vehicle_id String,
  pickup_ts DateTime,
  dropoff_ts DateTime,
  pickup_date Date,
  pu_location_id Nullable(Int32),
  do_location_id Nullable(Int32),
  trip_distance Nullable(Float64),
  passenger_count Nullable(Float64),
  total_amount Nullable(Float64),
  duration_min Nullable(Float64),
  speed_kmh_avg Nullable(Float64)
) ENGINE = MergeTree
PARTITION BY pickup_date
ORDER BY (pickup_ts, vehicle_id)
SETTINGS index_granularity = 8192;
"""

def main():
    client = Client(host=CH_HOST, port=CH_PORT, user=CH_USER, password=CH_PASSWORD)
    client.execute(f"CREATE DATABASE IF NOT EXISTS {CH_DATABASE}")
    client.execute(DDL)
    print(f"[schema] OK: {CH_DATABASE}.{CH_TABLE} en {CH_HOST}:{CH_PORT}")
    print(client.execute(f"DESCRIBE TABLE {CH_DATABASE}.{CH_TABLE}"))
    print(client.execute(f"SELECT count() FROM {CH_DATABASE}.{CH_TABLE}"))

if __name__ == "__main__":
    main()
