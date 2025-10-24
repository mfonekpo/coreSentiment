from airflow.sdk import dag, task
from etl.extract import process_data
from etl.transform import transform_data
from etl.load import load_transformed_data, load_staging_data
import pendulum
from pendulum import duration
from pathlib import Path


@task.bash(
    retries=3,
    retry_delay=pendulum.duration(minutes=3)
)
def setup_directories():
    return "mkdir -p /opt/airflow/data /opt/airflow/transformed_data"


@task.bash(
    retries=3,
    retry_delay=pendulum.duration(minutes=3)
)
def download_data():
    return """
    wget https://dumps.wikimedia.org/other/pageviews/2025/2025-10/pageviews-20251007-120000.gz -O /opt/airflow/data/pageviews.gz
    """


@task.bash(
    retries=3,
    retry_delay=pendulum.duration(minutes=3)
)
def unzip_data():
    return "gunzip -f /opt/airflow/data/pageviews.gz"


@dag(
    dag_id="wiki_pageviews_pipeline",
    schedule="@once",
    catchup=False,
    default_args={
        "retries":1,
        "retry_delay":pendulum.duration(minutes=3)
    }
)
def pageviews_flow():
    setup_task = setup_directories()
    download_task = download_data()
    unzip_task = unzip_data()
    extract_task = process_data()
    transform_data_task = transform_data()
    # load_staging_task = load_staging_data()
    load_transformed_task = load_transformed_data()

    setup_task >> download_task >> unzip_task >> extract_task >> transform_data_task
    transform_data_task >> load_transformed_task


# Instantiate the DAG
pageviews_flow()

