from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

# Default arguments
default_args = {
    'owner': 'airquality',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5)
}

print("✅ Airflow DAG loaded")
# Define DAG
dag = DAG(
    'air_quality_pipeline',
    default_args=default_args,
    description='Air Quality Batch Pipeline',
    schedule_interval='0 0 1 * *',  # Monthly
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['air_quality', 'batch', 'monthly']
)

print("✅ DAG defined")
# Task 1: Check data availability
def check_data():
    import os
    data_path = "/data/raw/epa_air_quality.csv"
    if os.path.exists(data_path):
        print(f"✅ Data file found: {data_path}")
        return True
    else:
        raise FileNotFoundError(
            f"❌ Data file not found: {data_path}"
        )

# Task 2: Validate data
def validate_data():
    import pandas as pd
    df = pd.read_csv("/data/raw/epa_air_quality.csv")
    print(f"✅ Total records: {len(df)}")
    print(f"✅ Columns: {df.columns.tolist()}")
    print(f"✅ Sample data:")
    print(df.head())
    return True

print("✅ Tasks defined")
# Task 3: Ingest data to Bronze layer
def ingest_to_bronze():
    import pandas as pd
    import shutil
    import os

    # Create bronze directory
    os.makedirs("/data/bronze", exist_ok=True)

    # Copy raw data to bronze layer
    shutil.copy(
        "/data/raw/epa_air_quality.csv",
        "/data/bronze/epa_air_quality.csv"
    )

    # Validate copy
    df = pd.read_csv("/data/bronze/epa_air_quality.csv")
    print(f"✅ Bronze layer ingested")
    print(f"✅ Total records: {len(df)}")
    print(f"✅ Columns: {df.columns.tolist()}")
    return True

print("✅ Bronze ingestion task defined")
# Task 4: Run Bronze to Silver Spark job
def run_bronze_to_silver():
    import subprocess
    result = subprocess.run(
        [
            "spark-submit",
            "/jobs/bronze_to_silver.py"
        ],
        capture_output=True,
        text=True
    )
    print(result.stdout)
    if result.returncode != 0:
        raise Exception(
            f"❌ Bronze to Silver job failed: {result.stderr}"
        )
    print("✅ Bronze to Silver job completed")
    return True

# Task 5: Run Silver to Gold Spark job
def run_silver_to_gold():
    import subprocess
    result = subprocess.run(
        [
            "spark-submit",
            "/jobs/silver_to_gold.py"
        ],
        capture_output=True,
        text=True
    )
    print(result.stdout)
    if result.returncode != 0:
        raise Exception(
            f"❌ Silver to Gold job failed: {result.stderr}"
        )
    print("✅ Silver to Gold job completed")
    return True

print("✅ Spark tasks defined")
# Define all tasks
with dag:

    task_check_data = PythonOperator(
        task_id='check_data',
        python_callable=check_data
    )

    task_validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data
    )

    task_ingest_bronze = PythonOperator(
        task_id='ingest_to_bronze',
        python_callable=ingest_to_bronze
    )

    task_bronze_to_silver = PythonOperator(
        task_id='bronze_to_silver',
        python_callable=run_bronze_to_silver
    )

    task_silver_to_gold = PythonOperator(
        task_id='silver_to_gold',
        python_callable=run_silver_to_gold
    )

    # Define task order
    task_check_data >> \
    task_validate_data >> \
    task_ingest_bronze >> \
    task_bronze_to_silver >> \
    task_silver_to_gold

print("✅ DAG pipeline order defined")
