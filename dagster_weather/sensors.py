# sensors.py
import requests
from dagster import sensor, RunRequest, SkipReason, SensorEvaluationContext

LAST_TEMP_KEY = "last_temp"

@sensor(job_name="etl_pipeline", minimum_interval_seconds=60)
def weather_change_sensor(context: SensorEvaluationContext):
    """
    Déclenche le pipeline ETL si la température a changé
    de plus de 2°C depuis la dernière exécution.
    """
    url = (
        "https://api.open-meteo.com/v1/forecast"
        "?latitude=48.85&longitude=2.35"
        "&current_weather=true"
    )

    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        current_temp = response.json()["current_weather"]["temperature"]
    except Exception as e:
        return SkipReason(f"Erreur API : {e}")

    last_temp = context.cursor
    if last_temp is None:
        context.update_cursor(str(current_temp))
        return SkipReason("Première exécution — température de référence enregistrée.")

    if abs(current_temp - float(last_temp)) >= 2.0:
        context.update_cursor(str(current_temp))
        return RunRequest(
            run_key=str(current_temp),
            tags={"triggered_by": "weather_change_sensor"}
        )

    return SkipReason(
        f"Pas de changement significatif "
        f"(actuel: {current_temp}°C, référence: {last_temp}°C)"
    )