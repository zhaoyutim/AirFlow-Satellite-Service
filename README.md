# AirFlow-Satellite-Service

## Project Overview
This repository, `AirFlow-Satellite-Service`, provides pipelines for performing deep learning inference on satellite imagery using Apache Airflow. These pipelines automate tasks such as downloading, preprocessing, and running inference on satellite data, and exporting results to the cloud. Detailed information about how to use this project can be found here. https://docs.google.com/document/d/1As_sEF2J2YtG2b7oHffV7mta8WvFXqwkModhyonKssU/edit?usp=sharing

## Repository Structure
- **`dags/`**: Contains all Airflow DAGs (Directed Acyclic Graphs) defining tasks and their dependencies. Each `.py` file corresponds to a specific satellite data pipeline.
- **`data/`**: Directory for input and output data. Raw satellite imagery is downloaded here, and inference results are stored.
- **`models/`**: Code for the deep learning models used in the pipelines.
- **`scripts/`**: Utility scripts for preprocessing satellite data, running models, and handling output data. These are invoked by the DAG tasks.
- **`slurm/`**: Contains the Slurm operator, temporary logs, and `sbatch` scripts.
- **`environment.yml`**: Lists Python dependencies, including Airflow, satellite data libraries (e.g., `rasterio`), and deep learning frameworks.
- **`README.md`**: Provides a high-level overview of the repository and instructions for usage.

### Example Directory Structure
```plaintext
├── dags/
│   ├── pipeline_a.py
│   └── pipeline_b.py
├── data/
├── models/
├── scripts/
│   ├── preprocess.py
│   └── inference.py
├── slurm/
│   └── operators.py
├── requirements.txt
└── README.md
```

> **Note:** I have kept comments in the scripts to a minimum, as I believe over-commenting can reduce code readability.

## Getting Started

### 1. Set Up Airflow

After installing Airflow, you'll need to configure it:

1. Open `airflow.cfg` located in the `/airflow` directory.
2. Update the `sql_alchemy_conn` variable to:

   ```plaintext
   postgresql+psycopg2://airflow_user:airflow_pass@localhost/airflow_db
   ```
3. Set `executor = LocalExecutor` in the config file.
4. Update the `dags_folder` variable to point to the `AirFlow-Satellite-Service/dags` folder.

### 2. Database Setup

Ensure PostgreSQL is installed in your Conda environment. Follow these steps to create and configure the database:

1. Initialize a local database by running:
   ```bash
   initdb -D local_db
   ```
2. Start the PostgreSQL server:
   ```bash
    pg_ctl -D local_db -l logfile start
   ```
3. Create a non-superuser:
   ```bash
    createuser mynonsuperuser
   ```
4. Create the Airflow database owned by the new user:
   ```bash
    createdb --owner=mynonsuperuser airflow_db
   ```

### 3. Set Up Airflow

To start Airflow for the first time, run:
   ```bash
    airflow standalone
   ```
This will initialize the database, create a user, and start all Airflow components. For background operation, start the services with:
   ```bash
    airflow webserver -p 8080 -D
    airflow scheduler -D
   ```
To stop these services, run:
   ```bash
    kill -9 `ps aux | grep airflow | awk '{print $2}'`
   ```
### 4. Initializing Fire Data Pipelines
To initialize the active fire and progression DAGs:

1. Download historical data from FIRMS by visiting [FIRMS NASA Download](https://firms.modaps.eosdis.nasa.gov/download/).
2. Request shapefiles for MODIS and VIIRS (NOAA-21) covering the entire current year.
3. Once downloaded, place the files in the following directories:
   - `data/MODIS/af`
   - `data/VIIRS/af`

   Rename each file to `data` so that each directory contains five files with different extensions, all named `data`.

## Tuna Yield Forecast Pipeline (ESA + NASA + NOAA)

A new Airflow DAG `dags/tuna_yield_dags.py` is included for tuna yield forecasting.

- It fetches environmental/remote-sensing signals from **NASA** (POWER API), **NOAA** (OISST ERDDAP), and **ESA** (chlorophyll proxy time series).
- It constructs **3D features** by expanding each signal across depth layers (`0m`, `50m`, `100m`) and temporal lags.
- It performs correlation analysis and selects the highest-correlation top-3 3D features.
- It trains a **LightGBM** multi-output model and predicts tuna yield for **day+3 to day+7**.
- Outputs are written under `data/tuna_forecast/`:
  - `tuna_environment_dataset.csv`
  - `selected_3d_features.json`
  - `tuna_yield_forecast.json`


## Tuna Forecast Frontend Dashboard

A stable dependency-free frontend is provided at `dashboard/app.py` (built on Python stdlib HTTP server) to visualize all environmental signals and tuna yield forecasts.

### Features
- Dashboard page for NASA/NOAA/ESA latest values and historical trend charts.
- Visualization of the selected top-3 correlated 3D features.
- 3-7 day tuna yield forecast chart and value list.
- API endpoint `GET /api/forecast` for programmatic access from any browser client.

### Run
```bash
python dashboard/app.py
```
Then open `http://localhost:8090`.
