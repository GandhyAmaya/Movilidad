
import asyncio
from app.consumers.hot_store_redis import consumer_hot

if __name__ == "__main__":
    asyncio.run(consumer_hot())
