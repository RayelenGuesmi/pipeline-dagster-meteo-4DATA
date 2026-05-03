# assets/stats.py
import pandas as pd
from dagster import asset
from dagster_weather.utils.metrics import track_pipeline

@asset(group_name="reporting", required_resource_keys={"postgres"})
def weather_stats(context, transformed_weather_data):
    """
    Calcule des statistiques de tendances météo et les stocke en base.
    Outil d'aide à la décision : min, max, moyenne, tendance horaire.
    """
    with track_pipeline("weather_stats"):
        df = transformed_weather_data.copy()
        df["time"] = pd.to_datetime(df["time"])
        df = df.sort_values("time")

        # Statistiques globales
        stats = {
            "temp_min": df["temp"].min(),
            "temp_max": df["temp"].max(),
            "temp_mean": round(df["temp"].mean(), 2),
            "temp_std": round(df["temp"].std(), 2),
        }

        # Statistiques par période de la journée
        df["hour"] = df["time"].dt.hour
        df["period"] = pd.cut(
            df["hour"],
            bins=[0, 6, 12, 18, 24],
            labels=["nuit (0-6h)", "matin (6-12h)", "après-midi (12-18h)", "soir (18-24h)"],
            right=False
        )
        period_stats = df.groupby("period", observed=True)["temp"].agg(
            ["mean", "min", "max"]
        ).round(2).reset_index()
        period_stats.columns = ["period", "temp_mean", "temp_min", "temp_max"]

        # Détection de tendance : hausse ou baisse sur les 24 prochaines heures
        first_24h = df.head(24)
        if len(first_24h) >= 2:
            trend = first_24h["temp"].iloc[-1] - first_24h["temp"].iloc[0]
            stats["trend_24h"] = round(trend, 2)
            stats["trend_direction"] = "hausse" if trend > 0 else "baisse" if trend < 0 else "stable"
        else:
            stats["trend_24h"] = 0
            stats["trend_direction"] = "stable"

        # Sauvegarde statistiques globales
        stats_df = pd.DataFrame([stats])
        engine = context.resources.postgres
        stats_df.to_sql("weather_stats", con=engine, if_exists="replace", index=False)

        # Sauvegarde statistiques par période
        period_stats.to_sql(
            "weather_stats_by_period", con=engine, if_exists="replace", index=False
        )

        context.log.info(f"Temp min: {stats['temp_min']}°C | max: {stats['temp_max']}°C | moyenne: {stats['temp_mean']}°C")
        context.log.info(f"Tendance 24h : {stats['trend_direction']} ({stats['trend_24h']:+.2f}°C)")

        return stats_df