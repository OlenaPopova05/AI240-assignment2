from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
import logging

import duckdb
import pandas as pd

from airflow.decorators import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.exceptions import AirflowFailException

DUCKDB_PATH = "/usr/local/airflow/data/support_calls.duckdb"
TELEPHONY_JSON_DIR = "/usr/local/airflow/data/telephony_json"
PIPELINE_NAME = "support_call_enrichment_pipeline"
MYSQL_CONN_ID = "mysql_support_calls"

logger = logging.getLogger(__name__)

def task_failure_alert(context):
    logger.error(
        "ALERT: Task %s in DAG %s failed.",
        context["task_instance"].task_id,
        context["dag"].dag_id,
    )

@dag(
    dag_id="support_call_enrichment_dag",
    schedule="0 * * * *",  # every hour
    start_date=datetime(2026, 3, 15),
    catchup=True, # Airflow will create backfill runs for past schedule intervals
    default_args={
        "owner": "airflow",
        "retries": 2, # retry twice on failure
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": task_failure_alert,
    },
)
def support_call_enrichment_dag():
    @task
    def detect_new_calls() -> list[dict]:
        # connect to DuckDB and ensure metadata table exists with watermark for this pipeline
        duck_con = duckdb.connect(DUCKDB_PATH)
        duck_con.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_metadata (
                pipeline_name VARCHAR PRIMARY KEY,
                last_loaded_call_time TIMESTAMP
            )
        """)

        # initialize watermark if pipeline not present yet
        existing = duck_con.execute(
            """
            SELECT last_loaded_call_time
            FROM pipeline_metadata
            WHERE pipeline_name = ?
            """,
            [PIPELINE_NAME],
        ).fetchone()

        if existing is None:
            # very old date so first run can pick everything
            duck_con.execute(
                """
                INSERT INTO pipeline_metadata (pipeline_name, last_loaded_call_time)
                VALUES (?, ?)
                """,
                [PIPELINE_NAME, "1900-01-01 00:00:00"],
            )
            last_loaded_call_time = "1900-01-01 00:00:00"
        else:
            last_loaded_call_time = existing[0]

        duck_con.close()

        mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)

        query = """
            SELECT
                call_id,
                employee_id,
                call_time,
                phone,
                direction,
                status
            FROM calls
            WHERE call_time > %s
            ORDER BY call_time, call_id
        """

        df_calls = mysql_hook.get_pandas_df(
            sql=query,
            parameters=(last_loaded_call_time,),
        )

        if df_calls.empty:
            logger.info("No new calls found.")
            return []
        
        df_calls["call_time"] = pd.to_datetime(df_calls["call_time"]).dt.strftime("%Y-%m-%d %H:%M:%S")

        logger.info(
            "Detected %s new calls after watermark %s.",
            len(df_calls),
            last_loaded_call_time,
        )
        return df_calls.to_dict(orient="records")

    @task
    def load_telephony_details(new_calls: list[dict]) -> list[dict]:
        if not new_calls:
            logger.info("No new calls received from detect_new_calls.")
            return []

        valid_records = []
        rejected_records = []

        for call in new_calls:
            call_id = call["call_id"]
            json_path = os.path.join(TELEPHONY_JSON_DIR, f"{call_id}.json")

            if not os.path.exists(json_path):
                logger.warning("Missing JSON file for call_id=%s: %s", call_id, json_path)
                rejected_records.append({
                    "call_id": call_id,
                    "error_reason": "Missing JSON file",
                    "logged_at": pd.Timestamp.utcnow(),
                })
                continue

            try:
                with open(json_path, "r", encoding="utf-8") as f:
                    payload = json.load(f)
            except Exception as e:
                logger.error("Failed to parse JSON for call_id=%s: %s", call_id, e)
                rejected_records.append({
                    "call_id": call_id,
                    "error_reason": f"Invalid JSON: {str(e)}",
                    "logged_at": pd.Timestamp.utcnow(),
                })
                continue

            required_fields = {"call_id", "duration_sec", "short_description"}
            if not required_fields.issubset(payload.keys()):
                logger.warning("Invalid JSON schema for call_id=%s: missing required fields.", call_id)
                rejected_records.append({
                    "call_id": call_id,
                    "error_reason": "Missing required fields",
                    "logged_at": pd.Timestamp.utcnow(),
                })
                continue

            if payload["call_id"] != call_id:
                logger.warning("Mismatched call_id in JSON for call_id=%s.", call_id)
                rejected_records.append({
                    "call_id": call_id,
                    "error_reason": "Mismatched call_id",
                    "logged_at": pd.Timestamp.utcnow(),
                })
                continue

            if not isinstance(payload["duration_sec"], int) or payload["duration_sec"] < 0:
                logger.warning("Invalid duration_sec for call_id=%s.", call_id)
                rejected_records.append({
                    "call_id": call_id,
                    "error_reason": "Invalid duration_sec",
                    "logged_at": pd.Timestamp.utcnow(),
                })
                continue

            if not isinstance(payload["short_description"], str) or not payload["short_description"].strip():
                logger.warning("Invalid short_description for call_id=%s.", call_id)
                rejected_records.append({
                    "call_id": call_id,
                    "error_reason": "Invalid short_description",
                    "logged_at": pd.Timestamp.utcnow(),
                })
                continue

            valid_records.append(payload)

        logger.info("Loaded %s valid telephony records.", len(valid_records))
        logger.info("Detected %s rejected telephony records.", len(rejected_records))

        if rejected_records:
            duck_con = duckdb.connect(DUCKDB_PATH)

            duck_con.execute("""
                CREATE TABLE IF NOT EXISTS telephony_rejections (
                    call_id INTEGER PRIMARY KEY,
                    error_reason VARCHAR,
                    logged_at TIMESTAMP
                )
            """)

            df_rejected = pd.DataFrame(rejected_records)
            duck_con.register("staging_rejections", df_rejected)

            duck_con.execute("""
                MERGE INTO telephony_rejections AS target
                USING staging_rejections AS source
                ON target.call_id = source.call_id
                WHEN MATCHED THEN UPDATE SET
                    error_reason = source.error_reason,
                    logged_at = source.logged_at
                WHEN NOT MATCHED THEN INSERT (
                    call_id,
                    error_reason,
                    logged_at
                ) VALUES (
                    source.call_id,
                    source.error_reason,
                    source.logged_at
                )
            """)

            duck_con.unregister("staging_rejections")
            duck_con.close()

            rejected_call_ids = [record["call_id"] for record in rejected_records]

            logger.error(
                "Rejected telephony JSON for call_ids=%s. Batch failed intentionally so watermark is not advanced.",
                rejected_call_ids,
            )

            raise AirflowFailException(
                f"Rejected telephony JSON for call_ids={rejected_call_ids}. "
                "Batch failed intentionally so watermark is not advanced."
            )

        return valid_records

    @task
    def transform_and_load_duckdb(new_calls: list[dict], telephony_records: list[dict]) -> str:
        if not new_calls:
            logger.info("No new calls to transform and load.")
            return "No new calls processed."

        if not telephony_records:
            logger.info("No valid telephony records found. Nothing will be loaded.")
            return "No valid telephony records processed."

        df_calls = pd.DataFrame(new_calls)

        if df_calls["call_id"].duplicated().any():
            duplicate_ids = df_calls[df_calls["call_id"].duplicated()]["call_id"].tolist()

            logger.error("Data quality check failed: duplicate call_id detected %s", duplicate_ids)

            raise AirflowFailException(
                f"Data quality check failed: duplicate call_id detected {duplicate_ids}"
            )
        
        df_telephony = pd.DataFrame(telephony_records)

        mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        employees_query = """
            SELECT
                employee_id,
                full_name,
                team,
                role,
                hire_date
            FROM employees
        """
        df_employees = mysql_hook.get_pandas_df(sql=employees_query)

        missing_employees = set(df_calls["employee_id"]) - set(df_employees["employee_id"])

        if missing_employees:
            logger.error("Data quality check failed: missing employees %s", sorted(missing_employees))

            raise AirflowFailException(
                f"Data quality check failed: missing employees {sorted(missing_employees)}"
            )

        # join calls + employees
        df_joined = df_calls.merge(df_employees, on="employee_id", how="inner")

        # join telephony data
        df_joined = df_joined.merge(df_telephony, on="call_id", how="inner")

        if df_joined.empty:
            logger.warning("Joined dataframe is empty after merges.")
            return "Joined dataframe is empty."

        # add load timestamp
        df_joined["loaded_at"] = pd.Timestamp.utcnow()

        duck_con = duckdb.connect(DUCKDB_PATH)

        duck_con.execute("""
            CREATE TABLE IF NOT EXISTS support_call_enriched (
                call_id INTEGER PRIMARY KEY,
                employee_id INTEGER,
                call_time TIMESTAMP,
                phone VARCHAR,
                direction VARCHAR,
                status VARCHAR,
                full_name VARCHAR,
                team VARCHAR,
                role VARCHAR,
                hire_date DATE,
                duration_sec INTEGER,
                short_description VARCHAR,
                loaded_at TIMESTAMP
            )
        """)

        duck_con.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_metadata (
                pipeline_name VARCHAR PRIMARY KEY,
                last_loaded_call_time TIMESTAMP
            )
        """)

        duck_con.register("staging_enriched_calls", df_joined)

        duck_con.execute("""
            MERGE INTO support_call_enriched AS target
            USING staging_enriched_calls AS source
            ON target.call_id = source.call_id
            WHEN MATCHED THEN UPDATE SET
                employee_id = source.employee_id,
                call_time = source.call_time,
                phone = source.phone,
                direction = source.direction,
                status = source.status,
                full_name = source.full_name,
                team = source.team,
                role = source.role,
                hire_date = source.hire_date,
                duration_sec = source.duration_sec,
                short_description = source.short_description,
                loaded_at = source.loaded_at
            WHEN NOT MATCHED THEN INSERT (
                call_id,
                employee_id,
                call_time,
                phone,
                direction,
                status,
                full_name,
                team,
                role,
                hire_date,
                duration_sec,
                short_description,
                loaded_at
            ) VALUES (
                source.call_id,
                source.employee_id,
                source.call_time,
                source.phone,
                source.direction,
                source.status,
                source.full_name,
                source.team,
                source.role,
                source.hire_date,
                source.duration_sec,
                source.short_description,
                source.loaded_at)
        """)

        # update watermark ONLY after successful insert
        max_call_time = df_joined["call_time"].max()

        duck_con.execute("""
            UPDATE pipeline_metadata
            SET last_loaded_call_time = ?
            WHERE pipeline_name = ?
        """, [max_call_time, PIPELINE_NAME])

        inserted_count = len(df_joined)

        duck_con.unregister("staging_enriched_calls")
        duck_con.close()

        logger.info("Loaded %s enriched rows into DuckDB.", inserted_count)
        logger.info("Updated watermark to %s.", max_call_time)

        return f"Loaded {inserted_count} rows successfully."

    new_calls = detect_new_calls()
    telephony_records = load_telephony_details(new_calls)
    transform_and_load_duckdb(new_calls, telephony_records)


dag = support_call_enrichment_dag()
