# assets/load.py
from dagster import asset
from dagster_weather.utils.metrics import track_pipeline

@asset(group_name="load", required_resource_keys={"postgres"})
def load_clean_data(context, transformed_weather_data):
    with track_pipeline("load"):
        engine = context.resources.postgres
        transformed_weather_data.to_sql(
            "weather_clean",
            con=engine,
            if_exists="replace",
            index=False
        )