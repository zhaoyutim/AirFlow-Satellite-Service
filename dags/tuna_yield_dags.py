import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

root_path = str(Path(__file__).resolve().parents[1]) + "/"
sys.path.insert(0, root_path)

from utils import config
from scripts.tuna_yield_forecast import run_pipeline


def run_tuna_forecast(output_dir: str, end_date: str, lat: float, lon: float):
    return run_pipeline(Path(output_dir), end_date=end_date, lat=lat, lon=lon)


dag = DAG(
    "tuna_yield_forecast",
    default_args=config.default_args,
    schedule_interval="0 2 * * *",
    description="Fetch ESA/NASA/NOAA environmental sensing features and forecast tuna yield for day+3 to day+7.",
    catchup=False,
)

with dag:
    forecast_task = PythonOperator(
        task_id="forecast_tuna_yield",
        python_callable=run_tuna_forecast,
        op_kwargs={
            "output_dir": root_path + "data/tuna_forecast",
            "end_date": "{{ ds }}",
            "lat": 23.5,
            "lon": -155.0,
        },
    )

    forecast_task
