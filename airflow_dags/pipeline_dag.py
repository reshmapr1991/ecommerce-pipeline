from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import pandas as pd
import os

default_args = {
    "owner": "reshma",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

DATA_DIR = "/opt/airflow/dags/data"

def validate_raw_data():
    import pandas as pd
    orders = pd.read_csv(f"{DATA_DIR}/olist_orders_dataset.csv")
    items  = pd.read_csv(f"{DATA_DIR}/olist_order_items_dataset.csv")

    print(f"Orders shape  : {orders.shape}")
    print(f"Items shape   : {items.shape}")
    print(f"Null in orders: {orders.isnull().sum().sum()}")

    assert len(orders) > 0, "Orders file is empty!"
    assert len(items) > 0, "Items file is empty!"
    print("✅ Raw data validation passed!")

def generate_report(**context):
    import pandas as pd

    # read processed files
    revenue = pd.read_csv(f"{DATA_DIR}/processed/revenue_by_category.csv")
    monthly = pd.read_csv(f"{DATA_DIR}/processed/monthly_revenue.csv")
    states  = pd.read_csv(f"{DATA_DIR}/processed/state_analysis.csv")

    print("="*50)
    print("OLIST ANALYTICS REPORT")
    print("="*50)
    print(f"\nTop 5 Categories by Revenue:")
    print(revenue.head())
    print(f"\nTop 5 States by Revenue:")
    print(states.head())
    print(f"\nTotal months analyzed: {len(monthly)}")
    print("="*50)

with DAG(
    dag_id="olist_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["portfolio", "olist"],
) as dag:

    validate = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
    )

    transform = BashOperator(
        task_id="spark_transform",
        bash_command="python /opt/airflow/dags/spark_transform.py",
    )

    report = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    validate >> transform >> report