import asyncio
from app.config import (
    PROJECT_NAME, TOP_N
)
from app.producer import producer
from app.consumers.hot_store_redis import consumer_hot
from app.consumers.cold_store_clickhouse import consumer_cold

async def main():
    print(f"[pipeline] arrancando '{PROJECT_NAME}' (TOP_N={TOP_N})")
    await asyncio.gather(
        producer(),
        consumer_hot(),  
        consumer_cold()  
    )
    print("[pipeline] terminado")

if __name__ == "__main__":
    asyncio.run(main())
