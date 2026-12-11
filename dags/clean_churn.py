import json

import pendulum
from airflow.decorators import dag, task


@dag(
    schedule="@once",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ETL"],
)
def clean_churn_dataset():
    import pandas as pd
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    @task()
    def create_table():
        from sqlalchemy import (
            Column,
            DateTime,
            Float,
            Integer,
            MetaData,
            String,
            Table,
            UniqueConstraint,
        )

        hook = PostgresHook(postgres_conn_id="destination_db")
        metadata = MetaData()
        Table(
            "clean_users_churn",
            metadata,
            Column("id", Integer, primary_key=True, autoincrement=True),
            Column("customer_id", String),
            Column("begin_date", DateTime),
            Column("end_date", DateTime),
            Column("type", String),
            Column("paperless_billing", String),
            Column("payment_method", String),
            Column("monthly_charges", Float),
            Column("total_charges", Float),
            Column("internet_service", String),
            Column("online_security", String),
            Column("online_backup", String),
            Column("device_protection", String),
            Column("tech_support", String),
            Column("streaming_tv", String),
            Column("streaming_movies", String),
            Column("gender", String),
            Column("senior_citizen", Integer),
            Column("partner", String),
            Column("dependents", String),
            Column("multiple_lines", String),
            Column("target", Integer),
            UniqueConstraint("customer_id", name="unique_clean_customer_constraint"),
        )
        metadata.create_all(hook.get_sqlalchemy_engine())

    @task()
    def extract() -> str:
        hook = PostgresHook(postgres_conn_id="destination_db")
        sql = "SELECT * FROM users_churn ORDER BY id"
        data = hook.get_pandas_df(sql).drop(columns="id")
        return data.to_json(
            orient="split", index=False, date_format="iso", double_precision=15
        )

    @task()
    def transform(payload: str) -> str:
        split_data = json.loads(payload)
        data = pd.DataFrame(split_data["data"], columns=split_data["columns"])
        data = data.drop_duplicates(subset="customer_id", keep="first").copy()

        charge_columns = ["monthly_charges", "total_charges"]
        charges = data[charge_columns].astype("float64")
        q1 = charges.quantile(0.25)
        q3 = charges.quantile(0.75)
        margin = 1.5 * (q3 - q1)
        outside = charges.lt(q1 - margin) | charges.gt(q3 + margin)
        data = data.loc[~outside.any(axis=1)].copy()

        charges = charges.loc[data.index]
        data[charge_columns] = charges.fillna(charges.median())

        service_columns = [
            "internet_service",
            "online_security",
            "online_backup",
            "device_protection",
            "tech_support",
            "streaming_tv",
            "streaming_movies",
            "multiple_lines",
        ]
        data[service_columns] = data[service_columns].fillna("No")

        profile_columns = [
            "type",
            "paperless_billing",
            "payment_method",
            "gender",
            "senior_citizen",
            "partner",
            "dependents",
        ]
        for column in profile_columns:
            modes = data[column].mode()
            if not modes.empty:
                data[column] = data[column].fillna(modes.iloc[0])

        integer_columns = ["senior_citizen", "target"]
        data[integer_columns] = data[integer_columns].astype("Int64")
        return data.to_json(
            orient="split", index=False, date_format="iso", double_precision=15
        )

    @task()
    def load(payload: str):
        data = json.loads(payload)
        hook = PostgresHook(postgres_conn_id="destination_db")
        hook.insert_rows(
            table="clean_users_churn",
            replace=True,
            target_fields=data["columns"],
            replace_index=["customer_id"],
            rows=data["data"],
            commit_every=0,
        )

    created = create_table()
    extracted = extract()
    transformed = transform(extracted)
    load(transformed)

    created >> extracted


clean_churn_dataset()
