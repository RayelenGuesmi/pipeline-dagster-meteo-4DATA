# assets/elt.py
import pandas as pd
from dagster import asset
from dagster_weather.utils.metrics import track_pipeline
from sqlalchemy import text

@asset(group_name="elt", required_resource_keys={"postgres"})
def load_raw_data(context, raw_weather_data):
    with track_pipeline("elt_load_raw"):
        engine = context.resources.postgres
        df = pd.DataFrame({
            "time": raw_weather_data["hourly"]["time"],
            "temp": raw_weather_data["hourly"]["temperature_2m"]
        })
        df.to_sql(
            "weather_raw",
            con=engine,
            if_exists="replace",
            index=False
        )

@asset(group_name="elt", required_resource_keys={"postgres"})
def transform_in_db(context, load_raw_data):
    with track_pipeline("elt_transform_in_db"):
        engine = context.resources.postgres
        query = """
        DROP TABLE IF EXISTS weather_clean;
        CREATE TABLE weather_clean AS
        SELECT *
        FROM weather_raw
        WHERE temp IS NOT NULL
        """
        with engine.begin() as conn:
            for stmt in query.strip().split(";"):
                if stmt.strip():
                    conn.execute(text(stmt))