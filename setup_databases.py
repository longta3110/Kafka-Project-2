from pathlib import Path

import psycopg

from settings import SOURCE_DSN, TARGET_DSN

ROOT = Path(__file__).resolve().parent


def setup(dsn, filename):
    with psycopg.connect(dsn, connect_timeout=5) as connection:
        connection.execute((ROOT / filename).read_text(encoding="utf-8"))
    print(f"Applied {filename} to the project2_cdc schema")


if __name__ == "__main__":
    setup(TARGET_DSN, "target.sql")
    setup(SOURCE_DSN, "source.sql")
