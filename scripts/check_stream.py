
import redis

REDIS_URL = "redis://localhost:6379/0"
STREAM_KEY = "trips_stream"

r = redis.from_url(REDIS_URL, decode_responses=True)

print("XLEN", STREAM_KEY, ":", r.xlen(STREAM_KEY))

print("\nXRANGE ejemplo de 3 entradas:")
for msg_id, fields in r.xrange(STREAM_KEY, min="-", max="+", count=10):
    print(msg_id, fields)
