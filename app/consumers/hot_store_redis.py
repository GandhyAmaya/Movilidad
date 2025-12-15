import asyncio
import redis
from datetime import datetime

from app.config import (
    REDIS_URL, STREAM_KEY,
    GROUP_HOT, GROUP_HOT_START_ID, CONSUMER_HOT,
    READ_COUNT_HOT, BLOCK_MS_HOT,
    HOT_TTL_SECONDS, UPDATE_IF_NEWER
)

def parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        ts_norm = ts.replace("Z", "+00:00") if "Z" in ts else ts
        return datetime.fromisoformat(ts_norm)
    except Exception:
        return None

def should_update(r: redis.Redis, vehicle_id: str, new_dropoff_iso: str) -> bool:
    if not UPDATE_IF_NEWER:
        return True
    key = f"last:{vehicle_id}"
    cur = r.hget(key, "dropoff_ts")
    if not cur:
        return True
    new_dt = parse_iso(new_dropoff_iso)
    cur_dt = parse_iso(cur)
    if new_dt is None:
        return False
    if cur_dt is None:
        return True
    return new_dt >= cur_dt

def upsert_last(r: redis.Redis, evt: dict):
    key = f"last:{evt['vehicle_id']}"
    r.hset(key, mapping={
        "pickup_ts":       evt.get("pickup_ts", ""),
        "dropoff_ts":      evt.get("dropoff_ts", ""),
        "pu_location_id":  evt.get("pu_location_id", ""),
        "do_location_id":  evt.get("do_location_id", ""),
        "trip_distance":   evt.get("trip_distance", ""),
        "passenger_count": evt.get("passenger_count", ""),
        "total_amount":    evt.get("total_amount", ""),
        "duration_min":    evt.get("duration_min", ""),
        "speed_kmh_avg":   evt.get("speed_kmh_avg", ""),
    })
    if HOT_TTL_SECONDS > 0:
        r.expire(key, HOT_TTL_SECONDS)

async def consumer_hot():
    r = redis.from_url(REDIS_URL, decode_responses=True)

    # Crea el grupo si no existe
    try:
        r.xgroup_create(
            name=STREAM_KEY,
            groupname=GROUP_HOT,
            id=GROUP_HOT_START_ID,
            mkstream=True
        )
        print(f"[hot] grupo creado: {GROUP_HOT} (start_id={GROUP_HOT_START_ID})")
    except redis.ResponseError:
        print(f"[hot] grupo existente: {GROUP_HOT}")

    print(f"[hot] listening group={GROUP_HOT} consumer={CONSUMER_HOT}")
    while True:
        resp = r.xreadgroup(
            groupname=GROUP_HOT,
            consumername=CONSUMER_HOT,
            streams={STREAM_KEY: ">"},
            count=READ_COUNT_HOT,
            block=BLOCK_MS_HOT
        )
        if not resp:
            await asyncio.sleep(0.2)
            continue

        for _stream, msgs in resp:
            for msg_id, fields in msgs:
                try:
                    vid = fields.get("vehicle_id")
                    dop = fields.get("dropoff_ts")
                    if vid and dop and should_update(r, vid, dop):
                        upsert_last(r, fields)
                    r.xack(STREAM_KEY, GROUP_HOT, msg_id)
                except Exception as e:
                    print(f"[hot][WARN] error {msg_id}: {e}")
                    r.xack(STREAM_KEY, GROUP_HOT, msg_id)

if __name__ == "__main__":
    asyncio.run(consumer_hot())
