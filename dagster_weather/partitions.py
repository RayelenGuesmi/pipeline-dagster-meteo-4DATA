# partitions.py
from dagster import DailyPartitionsDefinition, define_asset_job, AssetSelection

daily_partitions = DailyPartitionsDefinition(start_date="2025-01-01")

etl_partitioned_job = define_asset_job(
    name="etl_partitioned_pipeline",
    selection=AssetSelection.groups("extract", "transform", "load"),
    partitions_def=daily_partitions,
)