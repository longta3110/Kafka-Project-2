CREATE SCHEMA IF NOT EXISTS project2_cdc;

CREATE TABLE IF NOT EXISTS project2_cdc.employees (
    emp_id INTEGER PRIMARY KEY,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    dob DATE,
    city VARCHAR(100),
    salary INTEGER
);

CREATE TABLE IF NOT EXISTS project2_cdc.employee_progress (
    emp_id INTEGER PRIMARY KEY,
    last_cdc_id BIGINT NOT NULL
);
