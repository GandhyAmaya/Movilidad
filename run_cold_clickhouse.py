
import asyncio
from app.consumers.cold_store_clickhouse import consumer_cold

if __name__ == "__main__":
    asyncio.run(consumer_cold())
