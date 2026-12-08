import json

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook


TABLE_NAME = "alt_users_churn"


def create_table():
    hook = PostgresHook(postgres_conn_id="destination_db")
    hook.run(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            id SERIAL PRIMARY KEY,
            customer_id VARCHAR NOT NULL UNIQUE,
            begin_date TIMESTAMP,
            end_date TIMESTAMP,
            type VARCHAR,
            paperless_billing VARCHAR,
            payment_method VARCHAR,
            monthly_charges DOUBLE PRECISION,
            total_charges DOUBLE PRECISION,
            internet_service VARCHAR,
            online_security VARCHAR,
            online_backup VARCHAR,
            device_protection VARCHAR,
            tech_support VARCHAR,
            streaming_tv VARCHAR,
            streaming_movies VARCHAR,
            gender VARCHAR,
            senior_citizen INTEGER,
            partner VARCHAR,
            dependents VARCHAR,
            multiple_lines VARCHAR,
            target INTEGER
        )
        """
    )


def extract(**kwargs):
    ti = kwargs["ti"]
    hook = PostgresHook(postgres_conn_id="source_db")
    sql = """
        SELECT
            c.customer_id, c.begin_date, c.end_date, c.type,
            c.paperless_billing, c.payment_method, c.monthly_charges,
            c.total_charges, i.internet_service, i.online_security,
            i.online_backup, i.device_protection, i.tech_support,
            i.streaming_tv, i.streaming_movies, p.gender,
            p.senior_citizen, p.partner, p.dependents, ph.multiple_lines
        FROM contracts AS c
        LEFT JOIN internet AS i ON i.customer_id = c.customer_id
        LEFT JOIN personal AS p ON p.customer_id = c.customer_id
        LEFT JOIN phone AS ph ON ph.customer_id = c.customer_id
    """
    data = hook.get_pandas_df(sql)
    payload = json.loads(data.to_json(orient="split", index=False, date_format="iso"))
    ti.xcom_push(key="extracted_data", value=payload)


def transform(**kwargs):
    ti = kwargs["ti"]
    payload = ti.xcom_pull(task_ids="extract", key="extracted_data")
    data = pd.DataFrame(payload["data"], columns=payload["columns"])

    data["end_date"] = data["end_date"].replace({"No": None})
    data["target"] = data["end_date"].notna().astype(int)
    data["senior_citizen"] = data["senior_citizen"].astype("Int64")
    data["total_charges"] = pd.to_numeric(
        data["total_charges"].replace(r"^\s*$", float("nan"), regex=True)
    )

    payload = json.loads(data.to_json(orient="split", index=False, date_format="iso"))
    ti.xcom_push(key="transformed_data", value=payload)


def load(**kwargs):
    ti = kwargs["ti"]
    payload = ti.xcom_pull(task_ids="transform", key="transformed_data")
    hook = PostgresHook(postgres_conn_id="destination_db")
    hook.insert_rows(
        table=TABLE_NAME,
        rows=payload["data"],
        target_fields=payload["columns"],
        replace=True,
        replace_index=["customer_id"],
        commit_every=0,
    )
