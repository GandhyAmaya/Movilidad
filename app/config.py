import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

def get_env(key: str, default=None, cast=str):
    val = os.getenv(key)
    if val is None:
        return default
    try:
        return cast(val) if cast else val
    except Exception:
        return default


# Proyecto
PROJECT_NAME   = get_env("PROJECT_NAME", "gps-pipeline")
PARQUET_PATH   = get_env("PARQUET_PATH", "data/yellow_tripdata_2025-01.parquet")
TOP_N          = get_env("TOP_N", 0, int)  # 0 = todo; >0 = usa head(TOP_N)

# Redis 
REDIS_URL      = get_env("REDIS_URL", "redis://localhost:6379/0")
STREAM_KEY     = get_env("STREAM_KEY", "trips_stream")

# Producer
BATCH_SIZE     = get_env("BATCH_SIZE", 1000, int)
SLEEP_MS       = get_env("SLEEP_MS", 200, int)

# HOT (estado operacional)
GROUP_HOT           = get_env("GROUP_HOT", "grp_hot")
GROUP_HOT_START_ID  = get_env("GROUP_HOT_START_ID", "$")  # "$" = solo nuevos; "0" = histórico
CONSUMER_HOT        = get_env("CONSUMER_HOT", "hot_1")
READ_COUNT_HOT      = get_env("READ_COUNT_HOT", 500, int)
BLOCK_MS_HOT        = get_env("BLOCK_MS_HOT", 2000, int)
HOT_TTL_SECONDS     = get_env("HOT_TTL_SECONDS", 0, int)
UPDATE_IF_NEWER     = get_env("UPDATE_IF_NEWER", 1, int) == 1

# COLD (analítico – ClickHouse)
GROUP_COLD          = get_env("GROUP_COLD", "grp_cold")
GROUP_COLD_START_ID = get_env("GROUP_COLD_START_ID", "$")
CONSUMER_COLD       = get_env("CONSUMER_COLD", "cold_1")
READ_COUNT_COLD     = get_env("READ_COUNT_COLD", 500, int)
BLOCK_MS_COLD       = get_env("BLOCK_MS_COLD", 2000, int)
FLUSH_EVERY_COLD    = get_env("FLUSH_EVERY_COLD", 2000, int)

# Idempotencia en COLD
IDEMPOTENCY_MODE    = get_env("IDEMPOTENCY_MODE", "batch")  # batch | none | global


# ClickHouse (OLAP)
CH_HOST      = get_env("CH_HOST", "localhost")
CH_PORT      = get_env("CH_PORT", 9001, int)
CH_USER      = get_env("CH_USER", "default")
CH_PASSWORD  = get_env("CH_PASSWORD", "")
CH_DATABASE  = get_env("CH_DATABASE", "gps")
CH_TABLE     = get_env("CH_TABLE", "trips")


# Observabilidad
LOG_LEVEL      = get_env("LOG_LEVEL", "INFO")
PRINT_METRICS  = get_env("PRINT_METRICS", 1, int) == 1
