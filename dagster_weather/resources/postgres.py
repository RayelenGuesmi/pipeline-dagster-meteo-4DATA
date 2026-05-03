# resources/postgres.py
import os
from dagster import resource
from sqlalchemy import create_engine

@resource
def postgres_resource(_context):
    # Utilise la variable DATABASE_URL définie dans docker-compose.yml
    database_url = os.environ["DATABASE_URL"]
    return create_engine(database_url)