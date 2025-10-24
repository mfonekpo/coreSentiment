import pandas as pd
from airflow.sdk import task
from pathlib import Path
import pendulum
from pendulum import duration

data_dir = Path("/opt/airflow/data")
output_dir = Path("/opt/airflow/transformed_data")


@task(
    retries=3,
    retry_delay=pendulum.duration(minutes=3)
)
def process_data(filename=f"{data_dir}/pageviews"):
    
    file_path = Path(filename) 
    
    if file_path.is_file():
        print(f"File {file_path} exists, processing...")
        data = pd.read_csv(
            file_path, 
            sep=r'\s+', # Using raw string is safer for regex separators
            header=None,
            names=['Domain_Code', 'page', 'pageviews', 'bytes'], 
            engine="python",
            na_filter=False,
            on_bad_lines='skip'
        ).replace({'""': ''}, regex=True)
        
    else:
        raise FileNotFoundError(f"Input file not found at: {file_path}. Cannot proceed with ETL.")
        
    print(f"Saving file to parquet format in {output_dir}")
    Path(output_dir).mkdir(parents=True, exist_ok=True) # Ensure output dir exists before saving
    data.to_parquet(f"{data_dir}/pageviews.parquet", index=False)

    print("data extracted successfully")
    return str(data_dir / "pageviews.parquet") # Return path for downstream task