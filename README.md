# coreSentiment

🚀 Overview
This project implements a robust Extract, Transform, and Load (ETL) pipeline using Apache Airflow (via the TaskFlow API) to process Wikimedia pageviews data. The pipeline downloads compressed log files, extracts specific domain metrics, filters for target companies (Amazon, Google, Apple, Microsoft.), and loads the resulting data into a PostgreSQL database into both staging and analytics schemas.

The entire environment is containerized using Docker Compose for reproducibility and portability.


📂 Project Structure
```md
.
├── docker-compose.yaml       # Defines Airflow, PostgreSQL, etc. services
├── dags                      # Airflow DAG files
│   └── pageviews_etl.py      # Main DAG definition file
├── etl                       # Custom Python modules (our business logic)
│   ├── __init__.py           # Makes 'etl' a Python package
│   ├── extract.py
│   ├── transform.py
│   └── load.py
├── data                      # ⬅️ Local volume for raw & intermediate files (.gz, .txt)
├── transformed_data          # ⬅️ Local volume for transformed Parquet files
└── README.md
```



# 🛠️ Setup and Installation
Follow these steps to get the project running locally.

## Prerequisites
- Docker and Docker Compose installed on your system.

- An SMTP Server configured for Airflow alerts (e.g., Gmail App Password or Amazon SES credentials).

- Clone the repo to your local directory:

```bash
git clone https://github.com/mfonekpo/coreSentiment.git
```
- Navigate to the project directory:

```bash
cd coreSentiment
```
- Build and start the Docker containers in detached mode:

```bash
docker-compose up --build -d
```
- Access the Airflow web UI at `http://localhost:8080` and log in with the default credentials (username: `airflow`, password: `airflow`).
- Configure the SMTP settings in Airflow for email alerts:
  - Go to Admin -> Connections in the Airflow UI.
  - Edit the `smtp_default` connection with your SMTP server details.
  - Set the `From` email in Airflow's configuration to match your SMTP settings.
  - Test email alerts by triggering a task failure or using the Airflow CLI.
  - Ensure your SMTP server allows sending emails from the configured address.
  - Check your spam/junk folder if you do not see the test email in your inbox.
  - Refer to the Airflow documentation for detailed SMTP configuration options.
  - Restart the Airflow webserver and scheduler after making SMTP changes to apply the new settings.
  - Monitor the Airflow logs for any email sending errors.
  - Consider using a dedicated email service (like Amazon SES or SendGrid) for higher email deliverability if needed.
  - Ensure that your SMTP credentials are kept secure and not hard-coded in the DAG files.

- Setup your postgres user and database by accessing the PostgreSQL container:


# ✅ Usage
- The ETL pipeline is scheduled to run once. The dag triggered it .
- Monitor the DAG runs and task statuses in the Airflow web interface.
- Check the PostgreSQL database to verify that the data has been loaded correctly into the staging and analytics schemas.
- Transformed Parquet files will be stored in the `transformed_data` directory on your host machine.
- Logs and intermediate files will be stored in the `logs` and `data` directories respectively.

# 🏃 Running the Pipeline
1. Create Connection
In the Airflow UI, go to Admin > Connections.

Create a new Postgres connection named: pageviews_database

Set the following connection details (matching the defaults in docker-compose.yaml):

- Host: postgres (the service name)

- Schema: airflow (or any default schema)

- Login: airflow

- Password: airflow

- Port: 5432

2. Trigger the DAG
Go to the DAGs view in the Airflow UI.

Locate the wiki_pageviews_pipeline DAG.

Toggle the DAG to On.

Click the Play button (Trigger DAG) to manually run the pipeline.

# 📊 Pipeline Flow (Dependencies)
The DAG defines a single sequential pipeline.

- setup_directories: Ensures container directories are ready.

- download_data: Fetches the compressed .gz log file.

- unzip_data: Decompresses the file (produces pageviews raw text file).

- extract_task: Reads the raw file, converts to Parquet (pageviews.parquet).

- transform_data_task: Reads Parquet, filters for target pages, and creates the transformed dataset.

- Fan-Out (Parallel Loading):

load_staging_task: Loads ALL data into staging.pageviews.

load_transformed_task: Loads FILTERED data into analytics.pageviews.

- To stop the services, run:
```bash
docker-compose down
```