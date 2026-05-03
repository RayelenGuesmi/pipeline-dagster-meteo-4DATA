# assets/transform.py
import pandas as pd
from dagster import asset
from dagster_weather.utils.metrics import track_pipeline

@asset(group_name="transform")
def transformed_weather_data(raw_weather_data):
    with track_pipeline("transform"):
        df = pd.DataFrame({
            "time": raw_weather_data["hourly"]["time"],
            "temp": raw_weather_data["hourly"]["temperature_2m"]
        })
        df = df.dropna()
        return df