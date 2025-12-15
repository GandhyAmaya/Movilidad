import asyncio
import hashlib
from datetime import datetime
from dateutil import parser

import redis
from clickhouse_driver import Client

from app.config import (
    REDIS_URL, STREAM_KEY,
    GROUP_COLD, GROUP_COLD_START_ID, CONSUMER_COLD,
    READ_COUNT_COLD, BLOCK_MS_COLD, FLUSH_EVERY_COLD,
    CH_HOST, CH_PORT, CH_USER, CH_PASSWORD, CH_DATABASE, CH_TABLE
)


import math

def to_float(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return None if (isinstance(value, float) and math.isnan(value)) else float(value)
    if isinstance(value, str):
        v = value.strip()
        if v == "":
            return None
        try:
            f = float(v)
            return None if math.isnan(f) else f
        except ValueError:
            return None
    return None

def to_int(value):
    if value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        v = value.strip()
        if v == "":
            return None
        try:
            return int(v)
        except ValueError:
            try:
                return int(float(v))
            except ValueError:
                return None
    return None


def parse_iso_auto(s: str | None) -> datetime | None:
    if not s:
        return None
    try:
        s_norm = s.replace("Z", "+00:00") if "Z" in s else s
        return parser.isoparse(s_norm)
    except Exception:
        return None

def derive_metrics(pickup_ts: datetime | None, dropoff_ts: datetime | None, trip_distance: float | None):
    duration_min = None
    speed_kmh_avg = None
    if pickup_ts and dropoff_ts:
        duration_min = max(0.0, (dropoff_ts - pickup_ts).total_seconds() / 60.0)
        if trip_distance is not None and duration_min and duration_min > 0:
            speed_kmh_avg = (trip_distance * 1.60934) / (duration_min / 60.0)
    return duration_min, speed_kmh_avg

def make_event_key(vehicle_id: str, pickup_ts: datetime, dropoff_ts: datetime) -> str:
    raw = f"{vehicle_id}|{pickup_ts.isoformat()}|{dropoff_ts.isoformat()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def ch_client() -> Client:
    return Client(
        host=CH_HOST, port=CH_PORT, user=CH_USER, password=CH_PASSWORD, database=CH_DATABASE,
        settings={
            "insert_quorum": 1,
            "date_time_input_format": "best_effort",
            "types_check": True
        }
    )


def ch_insert_rows(client: Client, rows: list[tuple]):
    
    if not rows:
        return
    client.execute(
        f"""
        INSERT INTO {CH_DATABASE}.{CH_TABLE} (
          event_key, vehicle_id, pickup_ts, dropoff_ts, pickup_date,
          pu_location_id, do_location_id, trip_distance, passenger_count,
          total_amount, duration_min, speed_kmh_avg
        ) VALUES
        """,
        rows
    )

async def consumer_cold():
    r = redis.from_url(REDIS_URL, decode_responses=True)
    client = ch_client()

    try:
        r.xgroup_create(
            name=STREAM_KEY,
            groupname=GROUP_COLD,
            id=GROUP_COLD_START_ID,
            mkstream=True
        )
        print(f"[cold] grupo creado: {GROUP_COLD} (start_id={GROUP_COLD_START_ID})")
    except redis.ResponseError:
        print(f"[cold] grupo existente: {GROUP_COLD}")

    print(f"[cold] listening group={GROUP_COLD} consumer={CONSUMER_COLD}")

    buffer_rows: list[tuple] = []
    buffer_msg_ids: list[str] = []
    dedup_batch: set[str] = set()

    while True:
        resp = r.xreadgroup(
            groupname=GROUP_COLD,
            consumername=CONSUMER_COLD,
            streams={STREAM_KEY: ">"},
            count=READ_COUNT_COLD,
            block=BLOCK_MS_COLD
        )
        if not resp:
            if buffer_rows:
                try:
                    ch_insert_rows(client, buffer_rows)
                    for mid in buffer_msg_ids:
                        r.xack(STREAM_KEY, GROUP_COLD, mid)
                except Exception as e:
                    print(f"[cold][ERROR] insert batch falló: {e}")
                finally:
                    buffer_rows.clear()
                    buffer_msg_ids.clear()
                    dedup_batch.clear()
            await asyncio.sleep(0.2)
            continue

        for _stream, msgs in resp:
            for msg_id, fields in msgs:
                try:
                    vehicle_id = fields.get("vehicle_id")
                    pickup_ts  = parse_iso_auto(fields.get("pickup_ts"))
                    dropoff_ts = parse_iso_auto(fields.get("dropoff_ts"))
                    if not vehicle_id or not pickup_ts or not dropoff_ts:
                        r.xack(STREAM_KEY, GROUP_COLD, msg_id)
                        continue


                    pu_location_id = to_int(fields.get("pu_location_id"))
                    do_location_id = to_int(fields.get("do_location_id"))

                    trip_distance  = to_float(fields.get("trip_distance"))
                    passenger_count= to_float(fields.get("passenger_count"))
                    total_amount   = to_float(fields.get("total_amount"))


                    duration_min, speed_kmh_avg = derive_metrics(pickup_ts, dropoff_ts, trip_distance)
                    
                    if duration_min is None:

                        duration_min = to_float(fields.get("duration_min"))
                    if speed_kmh_avg is None:
                        speed_kmh_avg = to_float(fields.get("speed_kmh_avg"))

                    pickup_date = pickup_ts.date()

                    event_key = make_event_key(vehicle_id, pickup_ts, dropoff_ts)
                    if event_key in dedup_batch:
                        r.xack(STREAM_KEY, GROUP_COLD, msg_id)
                        continue
                    dedup_batch.add(event_key)


                    row = (
                        event_key,
                        str(vehicle_id),
                        pickup_ts,
                        dropoff_ts,
                        pickup_date,
                        pu_location_id,
                        do_location_id,
                        trip_distance,
                        passenger_count,
                        total_amount,
                        duration_min,
                        speed_kmh_avg
                    )

                    buffer_rows.append(row)
                    buffer_msg_ids.append(msg_id)

                    if len(buffer_rows) >= FLUSH_EVERY_COLD:
                        try:
                            if buffer_rows:
                                print("[cold][DEBUG] sample row:", buffer_rows[0])
                                
                            ch_insert_rows(client, buffer_rows)
                            for mid in buffer_msg_ids:
                                r.xack(STREAM_KEY, GROUP_COLD, mid)
                        except Exception as e:
                            print(f"[cold][ERROR] insert batch falló: {e}")
                        finally:
                            buffer_rows.clear()
                            buffer_msg_ids.clear()
                            dedup_batch.clear()

                except Exception as e:
                    print(f"[cold][WARN] error {msg_id}: {e}")
                    r.xack(STREAM_KEY, GROUP_COLD, msg_id)

if __name__ == "__main__":
    asyncio.run(consumer_cold())
