# jobs.py
from dagster import define_asset_job, AssetSelection
from dagster_weather.partitions import daily_partitions

etl_job = define_asset_job(
    name="etl_pipeline",
    selection=AssetSelection.groups("extract", "transform", "load", "reporting")  # ← ajouté
)

elt_job = define_asset_job(
    name="elt_pipeline",
    selection=AssetSelection.groups("extract", "elt")
)

etl_partitioned_job = define_asset_job(
    name="etl_partitioned_pipeline",
    selection=AssetSelection.groups("extract", "transform", "load", "reporting"),
    partitions_def=daily_partitions,
)