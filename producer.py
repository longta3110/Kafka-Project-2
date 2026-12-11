import json
import logging
import time

import psycopg
from confluent_kafka import KafkaException, Producer
from psycopg.rows import dict_row

from settings import BATCH_SIZE, BOOTSTRAP, POLL_SECONDS, SOURCE_DSN, TOPIC

PRODUCER_LOCK = 704_002_001


def read_changes(connection):
    with connection.transaction():
        connection.execute("SET LOCAL lock_timeout = '500ms'")
        # Wait for in-flight employee writes before advancing an ID checkpoint.
        connection.execute("LOCK TABLE project2_cdc.employees IN SHARE MODE")
        return connection.execute(
            """
            SELECT c.cdc_id, c.emp_id, c.first_name, c.last_name,
                   c.dob, c.city, c.salary, c.action
            FROM project2_cdc.emp_cdc AS c
            JOIN project2_cdc.producer_progress AS p ON p.pipeline = 'employees'
            WHERE c.cdc_id > p.last_cdc_id
            ORDER BY c.cdc_id
            LIMIT %s
            """,
            (BATCH_SIZE,),
        ).fetchall()


def publish_changes(producer, changes):
    errors = []

    def delivered(error, _message):
        if error is not None:
            errors.append(error)

    try:
        for change in changes:
            dob = change["dob"]
            event = {**change, "dob": dob.isoformat() if dob is not None else None}
            producer.produce(
                TOPIC, key=str(change["emp_id"]), value=json.dumps(event),
                on_delivery=delivered,
            )
            producer.poll(0)
    finally:
        pending = producer.flush(12)

    if pending or errors:
        raise RuntimeError(f"{pending} pending, {len(errors)} delivery failures: {errors[:1]}")


def run():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 10_000,
    })
    with psycopg.connect(
        SOURCE_DSN, autocommit=True, connect_timeout=5, row_factory=dict_row
    ) as connection:
        lock = connection.execute(
            "SELECT pg_try_advisory_lock(%s) AS acquired", (PRODUCER_LOCK,)
        ).fetchone()
        if not lock["acquired"]:
            raise SystemExit("A Project 2 producer is already running for this source.")
        logging.info("Polling source changes and publishing to %s", TOPIC)
        while True:
            try:
                changes = read_changes(connection)
            except psycopg.errors.LockNotAvailable:
                time.sleep(POLL_SECONDS)
                continue
            if not changes:
                time.sleep(POLL_SECONDS)
                continue
            try:
                publish_changes(producer, changes)
            except (BufferError, KafkaException, RuntimeError):
                logging.exception("Kafka delivery failed. Retrying from the saved checkpoint.")
                time.sleep(1)
                continue
            last_cdc_id = changes[-1]["cdc_id"]
            connection.execute(
                """
                UPDATE project2_cdc.producer_progress
                SET last_cdc_id = %s WHERE pipeline = 'employees'
                """,
                (last_cdc_id,),
            )
            logging.info("Kafka acknowledged %s changes through cdc_id=%s", len(changes), last_cdc_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        while True:
            try:
                run()
            except psycopg.OperationalError:
                logging.exception("Source unavailable. Reconnecting from saved checkpoint.")
                time.sleep(2)
    except KeyboardInterrupt:
        pass
