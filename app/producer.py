
import asyncio
import pandas as pd
import redis

from app.config import PARQUET_PATH, TOP_N, REDIS_URL, STREAM_KEY, BATCH_SIZE, SLEEP_MS

def to_iso(dt):

    return dt.isoformat() if hasattr(dt, 'isoformat') else str(dt)

async def producer():
    r = redis.from_url(REDIS_URL, decode_responses=True)
    df = pd.read_parquet(PARQUET_PATH)
    if TOP_N and TOP_N > 0:
        df = df.head(TOP_N)
    print(f"[producer] leyendo {PARQUET_PATH} ({len(df)} filas)")

    batch = []
    for i, row in enumerate(df.to_dict(orient="records")):
        pickup = row.get("tpep_pickup_datetime")
        dropoff = row.get("tpep_dropoff_datetime")

        # Derivadas
        duration_min = None
        speed_kmh_avg = None
        if pickup and dropoff:
            try:
                duration_min = max(0.0, (dropoff - pickup).total_seconds() / 60.0)
                td = row.get("trip_distance")
                if td is not None and duration_min > 0:
                    speed_kmh_avg = (td * 1.60934) / (duration_min / 60.0)
            except Exception:
                pass

        event = {
            "pickup_ts":       to_iso(pickup),
            "dropoff_ts":      to_iso(dropoff),
            "pu_location_id":  str(row.get("PULocationID")),
            "do_location_id":  str(row.get("DOLocationID")),
            "trip_distance":   "" if row.get("trip_distance") is None else str(row.get("trip_distance")),
            "passenger_count": "" if row.get("passenger_count") is None else str(row.get("passenger_count")),
            "total_amount":    "" if row.get("total_amount") is None else str(row.get("total_amount")),
            "duration_min":    "" if duration_min is None else str(duration_min),
            "speed_kmh_avg":   "" if speed_kmh_avg is None else str(speed_kmh_avg),
            "vehicle_id":      str(row.get("PULocationID")),
        }
        batch.append(event)

        if (i + 1) % BATCH_SIZE == 0:
            for e in batch: r.xadd(STREAM_KEY, e)
            batch.clear()
            await asyncio.sleep(SLEEP_MS / 1000.0)

    for e in batch: r.xadd(STREAM_KEY, e)
    print(f"[producer] publicados {len(df)} eventos en '{STREAM_KEY}'")
