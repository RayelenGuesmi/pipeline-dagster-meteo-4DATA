# test/test_assets.py
import pytest
import pandas as pd
from unittest.mock import patch, MagicMock
from dagster import build_op_context
from dagster_weather.assets.transform import transformed_weather_data
from dagster_weather.assets.extract import raw_weather_data
from dagster_weather.assets.load import load_clean_data


# ─── TESTS TRANSFORM ───────────────────────────────────────────────

def test_transformation_basic():
    """La transformation retourne bien un DataFrame avec les bonnes colonnes."""
    mock_data = {
        "hourly": {
            "time": ["2024-01-01T00:00", "2024-01-01T01:00"],
            "temperature_2m": [10.5, 12.0]
        }
    }
    df = transformed_weather_data(mock_data)
    assert isinstance(df, pd.DataFrame)
    assert "time" in df.columns
    assert "temp" in df.columns
    assert len(df) == 2


def test_transformation_supprime_nan():
    """Les lignes avec température None doivent être supprimées."""
    mock_data = {
        "hourly": {
            "time": ["2024-01-01T00:00", "2024-01-01T01:00", "2024-01-01T02:00"],
            "temperature_2m": [10.5, None, 12.0]
        }
    }
    df = transformed_weather_data(mock_data)
    assert len(df) == 2
    assert df["temp"].isna().sum() == 0


def test_transformation_valeurs_correctes():
    """Les valeurs du DataFrame correspondent bien aux données d'entrée."""
    mock_data = {
        "hourly": {
            "time": ["2024-01-01T00:00"],
            "temperature_2m": [20.0]
        }
    }
    df = transformed_weather_data(mock_data)
    assert df["temp"].iloc[0] == 20.0
    assert df["time"].iloc[0] == "2024-01-01T00:00"


def test_transformation_toutes_nan():
    """Si toutes les températures sont None, le DataFrame doit être vide."""
    mock_data = {
        "hourly": {
            "time": ["2024-01-01T00:00", "2024-01-01T01:00"],
            "temperature_2m": [None, None]
        }
    }
    df = transformed_weather_data(mock_data)
    assert len(df) == 0


# ─── TESTS EXTRACT ─────────────────────────────────────────────────

def test_extract_retourne_dict():
    """L'extraction retourne bien un dictionnaire avec la clé 'hourly'."""
    mock_response = MagicMock()
    mock_response.status_code = 200
    mock_response.json.return_value = {
        "hourly": {
            "time": ["2024-01-01T00:00"],
            "temperature_2m": [15.0]
        }
    }
    with patch("dagster_weather.assets.extract.requests.get", return_value=mock_response):
        result = raw_weather_data()
    assert isinstance(result, dict)
    assert "hourly" in result


def test_extract_erreur_api():
    """Une réponse HTTP non-200 doit lever une exception."""
    mock_response = MagicMock()
    mock_response.status_code = 500
    with patch("dagster_weather.assets.extract.requests.get", return_value=mock_response):
        with pytest.raises(Exception, match="Erreur API"):
            raw_weather_data()


# ─── TESTS LOAD ────────────────────────────────────────────────────

def test_load_appelle_to_sql():
    """Le chargement appelle bien to_sql avec le bon nom de table."""
    mock_engine = MagicMock()
    context = build_op_context(resources={"postgres": mock_engine})
    df = pd.DataFrame({"time": ["2024-01-01"], "temp": [10.0]})

    with patch.object(pd.DataFrame, "to_sql") as mock_to_sql:
        load_clean_data(context, df)
        mock_to_sql.assert_called_once_with(
            "weather_clean",
            con=mock_engine,
            if_exists="replace",
            index=False
        )