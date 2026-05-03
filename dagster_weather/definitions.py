# definitions.py
from dagster import Definitions

from dagster_weather.assets import extract, load, transform, elt, stats
from dagster_weather.jobs import etl_job, elt_job
from dagster_weather.schedules import etl_daily_schedule, elt_daily_schedule
from dagster_weather.sensors import weather_change_sensor
from dagster_weather.partitions import daily_partitions, etl_partitioned_job
from dagster_weather.resources.postgres import postgres_resource
from dagster_weather.utils.metrics import start_metrics_server

start_metrics_server()

defs = Definitions(
    assets=[
        extract.raw_weather_data,
        transform.transformed_weather_data,
        load.load_clean_data,
        elt.load_raw_data,
        elt.transform_in_db,
        stats.weather_stats,        # ← ajouté
    ],
    jobs=[etl_job, elt_job, etl_partitioned_job],
    schedules=[etl_daily_schedule, elt_daily_schedule],
    sensors=[weather_change_sensor],
    resources={"postgres": postgres_resource}
)