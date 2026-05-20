import os


# Redis connection configuration
REDIS_HOST: str = os.environ["REDIS_HOST"]
REDIS_PORT: str | int = os.environ["REDIS_PORT"]
REDIS_PASSWORD: str = os.environ["REDIS_PASSWORD"]


# Cache configuration
CACHE_TYPE: str = os.environ["CACHE_TYPE"]


# Connection retry configuration
MAX_REDIS_RECONNECT_TRY: int = 5
