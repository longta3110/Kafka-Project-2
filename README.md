# Project 2 — Employee CDC

The pipeline uses PostgreSQL triggers to capture employee changes, Kafka to transport them, and a Python consumer to apply them to the destination. It reuses the existing Docker broker at `localhost:29092`, `pg_source` at port `5432`, and `pg_dst` at port `5433`.

Project 2 owns the `project2_cdc` schema in each database, the topic `kafka-project2.employee_cdc`, and the consumer group `kafka-project2`. Run the bundled `compose.yaml` from the repository root. Both Kafka repositories use the same Compose project name and local volumes, so a single running stack can serve both pipelines.

## Prepare the topic and database schemas

In VS Code PowerShell, start Docker Desktop and run:

```powershell
docker compose up -d
docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic kafka-project2.employee_cdc --partitions 1 --replication-factor 1

python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe setup_databases.py
```

Use the repository root for every command. The PostgreSQL login in the Compose file is a local development default.

`setup_databases.py` installs the source trigger and enqueues a snapshot of existing `project2_cdc.employees` rows on the first setup. It locks the employee table until the snapshot and trigger are installed, so later writes enter the same ordered change log. If the source table is empty on first setup, the snapshot has zero rows. For a snapshot demonstration on a fresh setup, create the source schema and employee table with the opening statements of `source.sql`, insert rows there, and then run `setup_databases.py`. Repeated setup keeps the existing checkpoint and tables.

## Run the pipeline

Open two PowerShell terminals in Project 2 and run one command in each:

```powershell
.\.venv\Scripts\python.exe consumer.py
```

```powershell
.\.venv\Scripts\python.exe producer.py
```

The producer polls every 200 ms when idle and saves its source checkpoint only after Kafka acknowledges the batch. It briefly waits for in-flight employee writes before reading a batch, so it can advance past committed change IDs without missing a transaction that commits late. The destination saves the latest applied change ID per employee in the same transaction as the row change. This also prevents an older replay from recreating a deleted employee. The consumer commits Kafka offsets after PostgreSQL. Malformed records stop the consumer with the offset in the error so they can be investigated.

## Demonstrate insert, update, and delete

Run this in a DBeaver SQL editor on **pg_source**. Note the returned `emp_id`:

```sql
INSERT INTO project2_cdc.employees (first_name, last_name, dob, city, salary)
VALUES ('Demo', 'Employee', DATE '1995-06-15', 'Chicago', 60000)
RETURNING emp_id;
```

Run each statement below separately on **pg_source**, replacing `123` with your returned ID:

```sql
UPDATE project2_cdc.employees SET salary = 65000 WHERE emp_id = 123;
DELETE FROM project2_cdc.employees WHERE emp_id = 123;
```

After each operation, query the source change log on **pg_source** and the employee table on **pg_dst**:

```sql
-- pg_source
SELECT cdc_id, action, emp_id, salary
FROM project2_cdc.emp_cdc
ORDER BY cdc_id DESC
LIMIT 10;
```

```sql
-- pg_dst
SELECT emp_id, first_name, last_name, city, salary
FROM project2_cdc.employees
ORDER BY emp_id;
```

The destination employee appears with salary 60000, changes to 65000, then disappears. Use **Ctrl+C** to stop each Python process. The source checkpoint and Kafka offsets persist across restarts.

Set `CDC_SOURCE_DSN`, `CDC_TARGET_DSN`, `KAFKA_BOOTSTRAP_SERVERS`, `CDC_TOPIC`, or `CDC_GROUP_ID` to override connection defaults.
