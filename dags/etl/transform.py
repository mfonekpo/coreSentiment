import pandas as pd
from airflow.sdk import task
from pathlib import Path
import pendulum
from pendulum import duration

data_dir = Path("/opt/airflow/data")
transform_dir = Path("/opt/airflow/transformed_data")
# data_dir.mkdir(parents=True, exist_ok=True)

@task(
    retries=3,
    retry_delay=pendulum.duration(minutes=1)
)
def transform_data(filename=f"{data_dir}/pageviews.parquet"):
    file_path = Path(filename)
    
    # 🛑 Crucial check: if the file is missing, fail the task
    if not file_path.is_file():
        raise FileNotFoundError(f"Input file not found at: {file_path}. Cannot transform.")
        
    print(f"File {file_path} exists, transforming...")
    data = pd.read_parquet(file_path)
    
    # 1. FIX: Correct Filtering Logic
    targets = {'amazon', 'google', 'facebook', "apple", "microsoft"}
    
    # Create the filter mask
    filter_mask = data['page'].str.lower().isin(targets)
    
    # Apply the mask correctly
    filtered = data.loc[filter_mask, :]
    
    # 2. FIX: Correct Dropping Logic
    # Remove rows where 'page' is an empty string (if that was your intent with data.drop[""])
    filtered = filtered[filtered['page'] != '']
    
    # Dropping unwanted columns
    filtered.drop(columns=['Domain_Code', "bytes"], inplace=True)

    print("saving transformed file to parquet format")
    # Ensure the output directory exists
    Path(transform_dir).mkdir(parents=True, exist_ok=True) 
    
    # The output path should be different from the input path, 
    # but based on your structure, you are overwriting the input file.
    # It is recommended to use a different file/directory for output.
    filtered.to_parquet(f"{transform_dir}/pageviews.parquet", index=False)
    
    return str(Path(transform_dir) / "pageviews.parquet") # Return the path