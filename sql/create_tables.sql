CREATE DATABASE IF NOT EXISTS call_center;
USE call_center;

CREATE TABLE IF NOT EXISTS employees (
    employee_id INT PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    team VARCHAR(50) NOT NULL,
    role VARCHAR(50) NOT NULL,
    hire_date DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS calls (
    call_id INT PRIMARY KEY,
    employee_id INT NOT NULL,
    call_time DATETIME NOT NULL,
    phone VARCHAR(20) NOT NULL,
    direction VARCHAR(20) NOT NULL,
    status VARCHAR(20) NOT NULL,
    CONSTRAINT fk_calls_employee
        FOREIGN KEY (employee_id) REFERENCES employees(employee_id)
);
