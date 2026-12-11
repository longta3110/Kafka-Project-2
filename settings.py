import os

SOURCE_DSN = os.getenv(
    "CDC_SOURCE_DSN", "postgresql://postgres:postgres@localhost:5432/postgres"
)
TARGET_DSN = os.getenv(
    "CDC_TARGET_DSN", "postgresql://postgres:postgres@localhost:5433/postgres"
)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("CDC_TOPIC", "kafka-project2.employee_cdc")
GROUP = os.getenv("CDC_GROUP_ID", "kafka-project2")
POLL_SECONDS = 0.2
BATCH_SIZE = 100
