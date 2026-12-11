import json
import logging
import time

import psycopg
from confluent_kafka import Consumer, KafkaException

from settings import BOOTSTRAP, GROUP, TARGET_DSN, TOPIC


def apply_change(connection, change):
    action = change["action"]
    if action not in {"SNAPSHOT", "INSERT", "UPDATE", "DELETE"}:
        raise ValueError(f"Unsupported CDC action: {action!r}")

    with connection.transaction():
        progress = connection.execute(
            """
            INSERT INTO project2_cdc.employee_progress (emp_id, last_cdc_id)
            VALUES (%(emp_id)s, %(cdc_id)s)
            ON CONFLICT (emp_id) DO UPDATE SET last_cdc_id = EXCLUDED.last_cdc_id
            WHERE employee_progress.last_cdc_id < EXCLUDED.last_cdc_id
            RETURNING last_cdc_id
            """,
            change,
        ).fetchone()
        if progress is None:
            return False

        if action == "DELETE":
            connection.execute(
                "DELETE FROM project2_cdc.employees WHERE emp_id = %(emp_id)s", change
            )
        else:
            connection.execute(
                """
                INSERT INTO project2_cdc.employees
                    (emp_id, first_name, last_name, dob, city, salary)
                VALUES
                    (%(emp_id)s, %(first_name)s, %(last_name)s, %(dob)s, %(city)s, %(salary)s)
                ON CONFLICT (emp_id) DO UPDATE SET
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    dob = EXCLUDED.dob,
                    city = EXCLUDED.city,
                    salary = EXCLUDED.salary
                """,
                change,
            )
    return True


def consume():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    try:
        consumer.subscribe([TOPIC])
        with psycopg.connect(TARGET_DSN, autocommit=True, connect_timeout=5) as connection:
            logging.info("Reading %s as %s", TOPIC, GROUP)
            while True:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    logging.warning("Kafka poll: %s", message.error())
                    continue

                try:
                    change = json.loads(message.value())
                    applied = apply_change(connection, change)
                except (KeyError, TypeError, ValueError, psycopg.DataError) as error:
                    raise RuntimeError(
                        f"Invalid CDC record at {message.topic()}[{message.partition()}]"
                        f" offset {message.offset()}. Offset left uncommitted."
                    ) from error

                for partition in consumer.commit(message=message, asynchronous=False):
                    if partition.error is not None:
                        raise KafkaException(partition.error)
                logging.info(
                    "%s %s emp_id=%s cdc_id=%s",
                    "Applied" if applied else "Already applied or superseded",
                    change["action"], change["emp_id"], change["cdc_id"],
                )
    finally:
        consumer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        while True:
            try:
                consume()
            except (KafkaException, psycopg.OperationalError, psycopg.errors.TransactionRollback):
                logging.exception("Connection or transaction interrupted. Resuming from Kafka.")
                time.sleep(2)
    except KeyboardInterrupt:
        pass
