import pandas as pd
import pendulum

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="prepare_churn_dataset",
    schedule="@once",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    tags=["churn"],
)
def prepare_churn_dataset():
    @task()
    def extract() -> pd.DataFrame:
        sql_query = """
            select
                c.customer_id, c.begin_date, c.end_date, c.type,
                c.paperless_billing, c.payment_method, c.monthly_charges,
                c.total_charges, i.internet_service, i.online_security,
                i.online_backup, i.device_protection, i.tech_support,
                i.streaming_tv, i.streaming_movies, p.gender,
                p.senior_citizen, p.partner, p.dependents, ph.multiple_lines
            from contracts as c
            left join internet as i on i.customer_id = c.customer_id
            left join personal as p on p.customer_id = c.customer_id
            left join phone as ph on ph.customer_id = c.customer_id
        """
        hook = PostgresHook("source_db")
        cnx = hook.get_conn()
        data = pd.read_sql(sql_query, cnx)
        cnx.close()
        return data

    @task()
    def transform(data: pd.DataFrame) -> pd.DataFrame:
        data = data.copy()
        data["end_date"] = data["end_date"].astype(object).replace("No", None)
        data["target"] = data["end_date"].notna().astype(int)
        return data

    @task()
    def load(data: pd.DataFrame) -> None:
        hook = PostgresHook("destination_db")
        hook.run("""
            CREATE TABLE IF NOT EXISTS users_churn (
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
        """)

        values = data.copy()
        values["total_charges"] = pd.to_numeric(
            values["total_charges"].replace(r"^\s*$", float("nan"), regex=True)
        )
        values = values.astype(object).where(values.notna(), None)
        rows = list(values.itertuples(index=False, name=None))

        hook.insert_rows(
            table="users_churn",
            rows=rows,
            target_fields=values.columns.tolist(),
            replace=True,
            replace_index=["customer_id"],
            commit_every=0,
        )

    data = extract()
    transformed_data = transform(data)
    load(transformed_data)


prepare_churn_dataset()
