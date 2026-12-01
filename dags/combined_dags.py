"""
combined_dags.py
Contains 4 groups of DAGs (merged from 4 separate files):
  1. table_update_dag_2                         (simple start -> end DAG that pushes an XCom)
  2. modified_table_dag_with_custom_operator    (Postgres table DAG + custom operator)
  3. dag_id_1 / dag_id_2 / dag_id_3             (3 DAGs generated from a config dict, with branching)
  4. etl_car_accident_data                      (pandas ETL on the crash CSV)
"""
from datetime import datetime, timedelta
import random

from airflow.sdk import DAG, dag, task, BaseOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.trigger_rule import TriggerRule


# =====================================================================
# 1) table_update_dag_2  (the DAG that the trigger DAG will run)
# =====================================================================
def end_task_function(**context):
    # Push a value to XCom so another DAG can read it later
    context["ti"].xcom_push(key="result", value=f"{context['run_id']} ended")


with DAG(
    dag_id="table_update_dag_2",
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="A simple DAG for table updates",
    schedule=None,
    start_date=datetime(2024, 6, 1),
    catchup=False,
) as table_update_dag_2:

    start_task = EmptyOperator(task_id="start")

    end_task = PythonOperator(
        task_id="end_task",
        python_callable=end_task_function,
    )

    start_task >> end_task


# =====================================================================
# 2) modified_table_dag_with_custom_operator
# =====================================================================
TABLE_NAME = "custom_table"


class PostgreSQLCountRows(BaseOperator):
    """Custom operator: counts rows of a Postgres table and returns the number (goes to XCom)."""

    template_fields = ("table_name",)

    def __init__(self, table_name: str, postgres_conn_id: str = "postgres_default", **kwargs):
        super().__init__(**kwargs)
        self.table_name = table_name
        self.postgres_conn_id = postgres_conn_id

    def execute(self, context):
        hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)
        count = hook.get_first(f"SELECT COUNT(*) FROM {self.table_name};")[0]
        self.log.info("Table %s has %s rows", self.table_name, count)
        return count


@dag(
    dag_id="modified_table_dag_with_custom_operator",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def modified_table_dag():

    @task.bash
    def print_process_start() -> str:
        return 'echo "Process started"'

    @task.bash
    def get_current_user() -> str:
        return "whoami"

    @task.branch
    def check_table_exist():
        hook = PostgresHook(postgres_conn_id="postgres_default")
        result = hook.get_records(f"SELECT to_regclass('{TABLE_NAME}');")
        return "create_table" if result[0][0] is None else "dummy_task"

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres_default",
        sql=f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            custom_id INTEGER NOT NULL,
            user_name VARCHAR(50) NOT NULL,
            timestamp TIMESTAMP NOT NULL
        );
        """,
    )
    
    # Dummy task
    @task.bash
    def dummy_task() -> str:
         return 'echo "Table already exists"'
    
    insert_row = SQLExecuteQueryOperator(
        task_id="insert_row",
        conn_id="postgres_default",
        sql=f"""
        INSERT INTO {TABLE_NAME} (custom_id, user_name, timestamp)
        VALUES (%(custom_id)s, %(user_name)s, %(timestamp)s);
        """,
        parameters={
            "custom_id": random.randint(1, 1000000),
            "user_name": "{{ ti.xcom_pull(task_ids='get_current_user') }}",
            "timestamp": "{{ ts }}",  # filled in at run time (not when the file is parsed)
        },
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    query_table = PostgreSQLCountRows(
        task_id="query_table",
        table_name=TABLE_NAME,
        postgres_conn_id="postgres_default",
    )

    # Dependencies
    t1= print_process_start()
    t2= get_current_user()
    t3= check_table_exist()
    t4= create_table
    t5= dummy_task()
    t6= insert_row
    t7= query_table
    
    t1 >> t2 >> t3
 
    t3 >> [t4, t5]
 
    t4 >> t6
    t5 >> t6
 
    t6 >> t7


modified_table_dag()


# =====================================================================
# 3) Three DAGs generated from a config dict (branching example)
# =====================================================================
config = {
    "dag_id_1": {"schedule": "@daily",  "start_date": datetime(2024, 1, 1), "table_name": "table_name_1"},
    "dag_id_2": {"schedule": "@hourly", "start_date": datetime(2024, 2, 1), "table_name": "table_name_2"},
    "dag_id_3": {"schedule": None,      "start_date": datetime(2024, 3, 1), "table_name": "table_name_3"},
}


def create_dag(dag_id, params):

    @dag(
        dag_id=dag_id,
        schedule=params["schedule"],
        start_date=params["start_date"],
        catchup=False,
    )
    def table_pipeline():

        @task.python
        def print_process_start():
            print(f"{dag_id} start processing tables in database: {params['table_name']}")

        @task.bash
        def get_current_user():
            return "whoami"

        @task.branch
        def check_table_exist():
            print(f"Checking if {params['table_name']} exists...")
            table_exists = True
            return "skip_create_table" if table_exists else "create_table"

        @task.python
        def create_table():
            print("creating table")

        @task.python
        def skip_create_table():
            print("table exists, skipping create")

        @task.python(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
        def insert_new_row():
            print("inserting new row")

        @task.python
        def query_the_table():
            print("querying the table")

        t1 = print_process_start()
        t2 = get_current_user()
        t3 = check_table_exist()
        t4 = create_table()
        t5 = skip_create_table()
        t6 = insert_new_row()
        t7 = query_the_table()

        t1 >> t2 >> t3
        t3 >> [t4, t5]
        [t4, t5] >> t6 >> t7

    return table_pipeline()


for _dag_id, _params in config.items():
    # globals() makes sure Airflow can "see" each generated DAG
    globals()[_dag_id] = create_dag(_dag_id, _params)


# =====================================================================
# 4) etl_car_accident_data
# =====================================================================
FILEPATH = "/opt/airflow/data/monroe-county-crash.csv"


@dag(
    dag_id="etl_car_accident_data",
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    start_date=datetime(2025, 1, 2),
    schedule=None,
    catchup=False,
)
def etl_car_accident_data():

    @task.python
    def download_data(filepath: str = FILEPATH) -> str:
        import pandas as pd

        df = pd.read_csv(filepath, encoding="ISO-8859-1")
        print(df.head())
        return filepath  # return only the path, not the data

    @task.python
    def count_accidents_per_year(filepath: str) -> dict:
        import pandas as pd

        df = pd.read_csv(filepath, encoding="ISO-8859-1")
        df.columns = df.columns.str.strip().str.lower()

        if "year" not in df.columns:
            raise KeyError("'year' column not found in the data")

        counts = df.groupby("year").size()
        return {str(year): int(count) for year, count in counts.items()}

    @task.python
    def print_results(accidents_per_year: dict) -> None:
        print("Accidents per year:")
        for year, count in accidents_per_year.items():
            print(f"Year: {year}, Accidents: {count}")

    path = download_data()
    counts = count_accidents_per_year(path)
    print_results(counts)


etl_car_accident_data()
