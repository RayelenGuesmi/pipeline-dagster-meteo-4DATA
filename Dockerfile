# -------- STAGE 1 : build --------
FROM python:3.10-slim AS builder

WORKDIR /app

# Dépendances système minimales
RUN apt-get update && apt-get install -y gcc && rm -rf /var/lib/apt/lists/*

# Copier uniquement requirements pour cache
COPY requirements.txt .

# Installer dépendances
RUN pip install --user --no-cache-dir --upgrade pip \
    && pip install --user --no-cache-dir -r requirements.txt

# -------- STAGE 2 : runtime --------
FROM python:3.10-slim

WORKDIR /app

# Copier dépendances installées
COPY --from=builder /root/.local /root/.local

# Ajouter PATH
ENV PATH=/root/.local/bin:$PATH

# Variables Python
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# Prometheus multiprocess  ← AJOUTE ICI
ENV PROMETHEUS_MULTIPROC_DIR=/tmp/prometheus_multiproc
RUN mkdir -p /tmp/prometheus_multiproc

# Copier code
COPY . .

# Port Dagster
EXPOSE 3000

# Lancer Dagster
CMD ["python", "-m", "dagster_weather.definitions", "dev", "-h", "0.0.0.0", "-p", "3000"]