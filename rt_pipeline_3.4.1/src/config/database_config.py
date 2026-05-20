import os


# Database configuration
DATABASE_URL: str = os.environ["TELEMETRY_DB_URL"]
DATABASE_NAME: str = os.environ["TELEMETRY_DB_NAME"]
DATABASE_USERNAME: str = os.environ["TELEMETRY_DB_USERNAME"]
DATABASE_PASSWORD: str = os.environ["TELEMETRY_DB_PASSWORD"]


# Connection retry configuration
MAX_RETRIES: int = 3
RETRY_DELAY: int = 1


# SSL Configuration
SSL_MODE: str = "require"


# Build connection string components
SSL_PARAMS: str = f"ssl=true&sslmode={SSL_MODE}"


# Connection string in the required format
DATABASE_CONNECTION_STRING: str = (
    f"postgres://{DATABASE_USERNAME}:{DATABASE_PASSWORD}@"
    f"{DATABASE_URL}/{DATABASE_NAME}?"
    f"{SSL_PARAMS}"
)