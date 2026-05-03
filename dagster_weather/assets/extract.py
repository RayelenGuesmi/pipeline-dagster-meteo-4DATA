# assets/extract.py
import requests
from dagster import asset
from dagster_weather.utils.metrics import track_pipeline

@asset(group_name="extract")
def raw_weather_data():
    with track_pipeline("extract"):
        url = "https://api.open-meteo.com/v1/forecast?latitude=48.85&longitude=2.35&hourly=temperature_2m"
        # simulation d'une erreur API pour tester les métriques
        # url = "https://api.open-meteo.com/v1/forecast?latitude=48.85&longitude=2.35&hourly=temperature_2m"
        response = requests.get(url)

        if response.status_code != 200:
            raise Exception("Erreur API")

        return response.json()