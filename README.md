# Pipeline de Données Météo avec Dagster

Pipeline de données de bout en bout orchestrée avec **Dagster**, récupérant les températures horaires de Paris via l'API open-meteo, les stockant dans **PostgreSQL**, et les monitorant via **Prometheus** et **Grafana**. Le tout est conteneurisé avec **Docker**.

---

## Table des matières

1. [Vue d'ensemble](#vue-densemble)
2. [Stack technique](#stack-technique)
3. [Architecture](#architecture)
4. [Structure du projet](#structure-du-projet)
5. [Explication détaillée de chaque composant](#explication-détaillée-de-chaque-composant)
6. [Installation et lancement](#installation-et-lancement)
7. [Utilisation](#utilisation)
8. [Tests](#tests)
9. [Monitoring](#monitoring)
10. [Grafana Dashboards](#grafana-dashboards)

---

## Vue d'ensemble

Ce projet implémente une pipeline de données météo complète suivant les approches **ETL** (Extract, Transform, Load) et **ELT** (Extract, Load, Transform). Il récupère automatiquement les températures heure par heure pour Paris, les nettoie, les stocke en base de données, et surveille les performances avec des dashboards en temps réel.

---

## Choix de conception
 
### Pourquoi l'API open-meteo ?
 
Plusieurs sources de données étaient envisageables (API Météo France, OpenWeatherMap, etc.). Nous avons choisi **open-meteo** pour plusieurs raisons :
- **Gratuite et sans clé API** — pas besoin de créer un compte ou de gérer des tokens, ce qui simplifie le déploiement
- **Données riches** — températures heure par heure sur 7 jours (168 valeurs par appel)
- **Fiable et bien documentée** — API REST simple avec des réponses JSON claires
- **Pas de limite de requêtes** pour un usage non commercial
### Pourquoi PostgreSQL et pas DuckDB ?
 
Le sujet proposait PostgreSQL ou DuckDB. Nous avons choisi **PostgreSQL** car :
- C'est une base de données **relationnelle robuste** adaptée aux données de production
- Il s'intègre parfaitement avec Docker via une image officielle
- SQLAlchemy supporte PostgreSQL nativement, ce qui simplifie le code
- DuckDB est excellent pour l'analyse locale mais moins adapté à une architecture multi-services conteneurisée
### Pourquoi implémenter ETL ET ELT ?
 
Le sujet demandait un pipeline ETL **ou** ELT. Nous avons choisi d'implémenter **les deux** pour illustrer la différence fondamentale entre les deux approches :
- **ETL** (`extract → transform → load`) : la transformation se fait en Python avec pandas avant l'insertion. Idéal quand la logique de transformation est complexe ou quand on veut contrôler finement les données.
- **ELT** (`extract → load → transform_in_db`) : on insère d'abord les données brutes, puis on transforme directement en SQL dans la base. Idéal pour les grandes volumétries où la base de données est plus performante que Python.
Les deux pipelines coexistent dans le projet avec des tables distinctes (`weather_clean` pour ETL, `weather_raw` pour ELT).
 
### Pourquoi Dagster et pas Airflow ?
 
**Dagster** a été choisi car il est orienté **assets** (données) plutôt que tâches. Cela signifie qu'on modélise ce qu'on produit (un DataFrame, une table) plutôt que ce qu'on exécute. Cette approche est plus moderne, plus lisible, et facilite le suivi de la fraîcheur des données. Dagster intègre aussi nativement les concepts de partitions, sensors et schedules sans plugins supplémentaires.
 
### Pourquoi Prometheus + Grafana pour le monitoring ?
 
- **Prometheus** est le standard de facto pour la collecte de métriques dans les architectures conteneurisées. Il scrape automatiquement l'endpoint `/metrics` toutes les 5 secondes.
- **Grafana** offre des dashboards interactifs et configurables sans code. L'association Prometheus + Grafana est la stack de monitoring la plus utilisée en production.
- Le mode **multiprocess Prometheus** a été nécessaire car Dagster lance chaque asset dans un subprocess séparé — sans ce mode, les compteurs en mémoire ne seraient pas agrégés correctement.
### Pourquoi Docker multi-stage ?
 
Le Dockerfile utilise un **build multi-stage** : un premier stage installe toutes les dépendances de compilation (gcc, pip), le second stage ne copie que les binaires compilés. Cela produit une image finale **plus légère** (pas d'outils de build inutiles) et **plus sécurisée** (surface d'attaque réduite).
 
### Pourquoi un Sensor plutôt qu'un Schedule fixe ?
 
Le sensor `weather_change_sensor` est plus intelligent qu'un schedule fixe : il ne déclenche le pipeline que si la température a changé de **±2°C**. Cela évite des runs inutiles quand les données n'ont pas évolué, économise des ressources, et rend le pipeline **event-driven** (piloté par les données) plutôt que time-driven.
 
---


## Stack technique

| Outil | Version | Rôle |
|---|---|---|
| **Dagster** | Latest | Orchestration du pipeline |
| **PostgreSQL** | 15 | Stockage des données |
| **Prometheus** | Latest | Collecte des métriques |
| **Grafana** | Latest | Visualisation des métriques |
| **Docker** | Latest | Conteneurisation multi-stage |
| **pandas** | 2.1.4 | Transformation des données |
| **SQLAlchemy** | <2.0 | Connexion base de données |
| **pytest** | Latest | Tests unitaires |

---

## Architecture

```
API open-meteo (Paris — lat: 48.85, lon: 2.35)
                    ↓
        raw_weather_data  (group: extract)
            ↓                   ↓
  transformed_weather_data    load_raw_data     (group: elt)
            ↓                   ↓
    load_clean_data       transform_in_db       (group: elt)
            ↓                   ↓
       weather_clean        weather_raw    ←── PostgreSQL
                    
Prometheus scrape :8000/metrics  →  Grafana :3001
```

### Flux ETL
```
extract → transform (pandas) → load (PostgreSQL weather_clean)
```

### Flux ELT
```
extract → load_raw (PostgreSQL weather_raw) → transform_in_db (SQL)
```

---

## Structure du projet

```
Projet_dagster/
├── docker-compose.yml              # 4 services : dagster, postgres, prometheus, grafana
├── Dockerfile                      # Multi-stage build Python 3.10
├── prometheus.yml                  # Config scrape dagster:8000 toutes les 5s
├── requirements.txt                # Dépendances Python
├── README.md                       # Documentation
├── pyproject.toml                  # Configuration pytest
├── dagster_weather/
│   ├── definitions.py              # Point d'entrée Dagster (enregistrement de tout)
│   ├── jobs.py                     # 3 jobs définis (etl, elt, partitionné)
│   ├── schedules.py                # 2 schedules automatiques
│   ├── sensors.py                  # 1 sensor basé sur les changements de température
│   ├── partitions.py               # Partitions journalières depuis 01/01/2025
│   ├── assets/
│   │   ├── extract.py              # Asset : appel API open-meteo
│   │   ├── transform.py            # Asset : nettoyage pandas
│   │   ├── load.py                 # Asset : insert PostgreSQL (ETL)
│   │   └── elt.py                  # Assets : insert brut + transform SQL (ELT)
│   ├── resources/
│   │   └── postgres.py             # Connexion SQLAlchemy PostgreSQL
│   └── utils/
│       └── metrics.py              # Prometheus multiprocess (counters + histogram)
└── test/
    └── test_assets.py              # 7 tests pytest (transform, extract, load)
```

---

## Explication détaillée de chaque composant

### 1. Extraction des données — `assets/extract.py`

```python
@asset(group_name="extract")
def raw_weather_data():
    url = "https://api.open-meteo.com/v1/forecast?latitude=48.85&longitude=2.35&hourly=temperature_2m"
    response = requests.get(url)
    return response.json()
```

C'est le **point de départ** de tout le pipeline. On appelle l'API open-meteo (gratuite, sans clé API) qui renvoie les températures heure par heure pour Paris sur 7 jours, soit 168 valeurs. Le résultat est un dictionnaire JSON brut.

---

### 2. Transformation Python — `assets/transform.py`

```python
@asset(group_name="transform")
def transformed_weather_data(raw_weather_data):
    df = pd.DataFrame({
        "time": raw_weather_data["hourly"]["time"],
        "temp": raw_weather_data["hourly"]["temperature_2m"]
    })
    df = df.dropna()
    return df
```

On convertit le JSON brut en **DataFrame pandas** propre. `dropna()` supprime les lignes où la température est manquante. C'est la phase **T** du ETL — on transforme les données **avant** de les stocker.

---

### 3. Chargement ETL — `assets/load.py`

```python
@asset(group_name="load", required_resource_keys={"postgres"})
def load_clean_data(context, transformed_weather_data):
    engine = context.resources.postgres
    transformed_weather_data.to_sql(
        "weather_clean", con=engine, if_exists="replace", index=False
    )
```

On insère le DataFrame nettoyé dans PostgreSQL dans la table `weather_clean`. `if_exists="replace"` signifie qu'à chaque run on recrée la table avec les données fraîches du jour.

---

### 4. Pipeline ELT — `assets/elt.py`

```python
# Étape 1 : insertion brute
@asset(group_name="elt")
def load_raw_data(context, raw_weather_data):
    df.to_sql("weather_raw", con=engine, if_exists="replace")

# Étape 2 : transformation directement en SQL
@asset(group_name="elt")
def transform_in_db(context, load_raw_data):
    query = """
    CREATE TABLE weather_clean AS
    SELECT * FROM weather_raw WHERE temp IS NOT NULL
    """
```

C'est l'approche **ELT** — on stocke d'abord les données brutes, puis on transforme directement en SQL dans la base. Contrairement à l'ETL, la transformation se fait **dans** la base de données et non en Python. Les deux approches coexistent pour illustrer les deux méthodes.

---

### 5. Ressource PostgreSQL — `resources/postgres.py`

```python
@resource
def postgres_resource(_context):
    database_url = os.environ["DATABASE_URL"]
    return create_engine(database_url)
```

C'est la **connexion à la base de données**. On utilise SQLAlchemy pour créer un moteur de connexion. L'URL vient de la variable d'environnement `DATABASE_URL` définie dans `docker-compose.yml`. Les assets qui ont besoin de PostgreSQL déclarent `required_resource_keys={"postgres"}`.

---

### 6. Les Jobs — `jobs.py`

```python
etl_job = define_asset_job(
    name="etl_pipeline",
    selection=AssetSelection.groups("extract", "transform", "load")
)

elt_job = define_asset_job(
    name="elt_pipeline",
    selection=AssetSelection.groups("extract", "elt")
)

etl_partitioned_job = define_asset_job(
    name="etl_partitioned_pipeline",
    selection=AssetSelection.groups("extract", "transform", "load"),
    partitions_def=daily_partitions,
)
```

Un job est un **groupe d'assets à exécuter ensemble dans un ordre précis**. `etl_job` enchaîne extract → transform → load. `elt_job` enchaîne extract → elt. `etl_partitioned_job` fait la même chose que l'ETL mais par tranche de date.

| Job | Assets sélectionnés |
|---|---|
| `etl_pipeline` | extract → transform → load |
| `elt_pipeline` | extract → elt (load_raw + transform_in_db) |
| `etl_partitioned_pipeline` | ETL avec partition journalière |

---
### 7. Les Schedules — `schedules.py`

```python
etl_daily_schedule = ScheduleDefinition(
    job=etl_job,
    cron_schedule="0 6 * * *",   # tous les jours à 6h UTC
)

elt_daily_schedule = ScheduleDefinition(
    job=elt_job,
    cron_schedule="0 7 * * *",   # tous les jours à 7h UTC
)
```

Ce sont des **tâches planifiées** (comme un cron Linux). Le pipeline ETL se déclenche automatiquement chaque matin à 6h UTC, le ELT à 7h. Sans schedule, il faudrait lancer le pipeline manuellement à chaque fois.

---

### 8. Le Sensor — `sensors.py`

```python
@sensor(job_name="etl_pipeline", minimum_interval_seconds=60)
def weather_change_sensor(context):
    current_temp = appel_api()
    last_temp = context.cursor   # température mémorisée du dernier check

    if abs(current_temp - float(last_temp)) >= 2.0:
        return RunRequest(...)   # déclenche le pipeline !

    return SkipReason("Pas de changement significatif")
```

Un sensor est un **déclencheur basé sur un événement**. Toutes les 60 secondes il vérifie la température actuelle. Si elle a changé de ±2°C par rapport à la dernière vérification, il déclenche automatiquement le pipeline ETL. C'est plus intelligent qu'un schedule fixe — on ne relance que si les données ont réellement changé.

---

### 9. Les Partitions — `partitions.py`

```python
daily_partitions = DailyPartitionsDefinition(start_date="2025-01-01")
```

Les partitions découpent les données par **tranche de temps**. Elles permettent de rejouer le pipeline sur une date précise (ex: "rejoue le 15 mars car les données étaient corrompues"). Sans partitions, un re-run écrase tout. Avec partitions, chaque jour est indépendant et peut être rejoué séparément.

---

### 10. Les Métriques — `utils/metrics.py`

```python
pipeline_runs_total    = Counter(...)      # compte les exécutions réussies
pipeline_failures_total = Counter(...)     # compte les échecs
pipeline_duration_seconds = Histogram(...) # mesure la durée d'exécution

@contextmanager
def track_pipeline(asset_name):
    # utilisé dans chaque asset : with track_pipeline("extract"):
    ...
```

Chaque asset est enveloppé dans `track_pipeline()` qui mesure automatiquement sa durée et compte ses succès/échecs. Ces métriques sont exposées sur `:8000/metrics` et collectées par Prometheus toutes les 5 secondes. Le mode **multiprocess** est obligatoire car Dagster lance chaque asset dans un subprocess séparé — sans ce mode, les compteurs en mémoire ne seraient pas partagés.

---

### 11. Docker — `docker-compose.yml` + `Dockerfile`

```yaml
services:
  postgres    # base de données → port 5434
  dagster     # orchestrateur + métriques :8000 → port 3000
  prometheus  # collecte métriques → port 9091
  grafana     # dashboards → port 3001
```

Docker permet de lancer les 4 services en une seule commande. Le Dockerfile est **multi-stage** : le stage 1 installe les dépendances Python, le stage 2 copie uniquement le résultat → image finale plus légère et plus sécurisée.

---

## Installation et lancement

### Prérequis

- **Docker Desktop** installé et lancé
- **Git** (optionnel, pour cloner le repo)

### Étapes

```bash
# 1. Cloner le projet
git clone <url-du-repo>
cd Projet_dagster

# 2. Lancer tous les services
docker compose up --build

# 3. Attendre que tout soit prêt (~2 minutes)
# Vous devez voir : "Serving dagster-webserver on http://0.0.0.0:3000"
```

### Accès aux interfaces

| Interface | URL | Identifiants |
|---|---|---|
| **Dagster UI** | http://localhost:3000 | — |
| **Grafana** | http://localhost:3001 | admin / admin |
| **Prometheus** | http://localhost:9091 | — |

---

## Utilisation

### Lancer le pipeline manuellement

1. Ouvrir **http://localhost:3000**
2. Cliquer sur **Assets** dans le menu gauche
3. Cliquer sur **Materialize all** en haut à droite
4. Attendre que les 5 assets deviennent verts

### Lancer un Job spécifique

1. Aller dans **Jobs**
2. Cliquer sur `etl_pipeline` ou `elt_pipeline`
3. Cliquer sur **Launchpad** → **Launch Run**

### Activer les Schedules

1. Aller dans **Automation** → **Schedules**
2. Activer le toggle de `etl_daily_schedule` ou `elt_daily_schedule`
3. Le pipeline se déclenchera automatiquement à l'heure configurée

### Activer le Sensor

1. Aller dans **Automation** → **Sensors**
2. Activer le toggle de `weather_change_sensor`
3. Aller dans l'onglet **Evaluations** pour suivre les vérifications en temps réel

### Rejouer une partition

1. Aller dans **Jobs** → `etl_partitioned_pipeline`
2. Cliquer sur **Partitions**
3. Sélectionner une date → **Launch**

### Vérifier les données en base

```bash
# Se connecter à PostgreSQL
docker exec -it postgres psql -U user -d weather_db

# Lister les tables
\dt

# Voir les données nettoyées (ETL)
SELECT * FROM weather_clean LIMIT 5;

# Voir les données brutes (ELT)
SELECT * FROM weather_raw LIMIT 5;

# Compter les lignes
SELECT COUNT(*) FROM weather_clean;

# Quitter
\q
```

---

## Tests

### Lancer les tests

```bash
# Via Docker (recommandé)
docker exec dagster pytest test/ -v

# En local (nécessite pip install -r requirements.txt)
pytest test/ -v
```

### Résultat attendu

```
test/test_assets.py::test_transformation_basic               PASSED
test/test_assets.py::test_transformation_supprime_nan        PASSED
test/test_assets.py::test_transformation_valeurs_correctes   PASSED
test/test_assets.py::test_transformation_toutes_nan          PASSED
test/test_assets.py::test_extract_retourne_dict              PASSED
test/test_assets.py::test_extract_erreur_api                 PASSED
test/test_assets.py::test_load_appelle_to_sql                PASSED

7 passed in 2.29s
```

### Ce que testent les tests

| Test | Ce qu'il vérifie |
|---|---|
| `test_transformation_basic` | Le DataFrame contient bien les colonnes `time` et `temp` |
| `test_transformation_supprime_nan` | `dropna()` supprime bien les lignes nulles |
| `test_transformation_valeurs_correctes` | Les valeurs correspondent aux données d'entrée |
| `test_transformation_toutes_nan` | Cas limite : toutes les valeurs nulles → DataFrame vide |
| `test_extract_retourne_dict` | L'API retourne bien un dict avec la clé `hourly` |
| `test_extract_erreur_api` | Une erreur HTTP 500 lève bien une exception |
| `test_load_appelle_to_sql` | `to_sql` est appelé avec les bons paramètres |

---

## Monitoring

### Vérifier les métriques Prometheus

```bash
# Voir les métriques brutes
docker exec dagster python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8000/metrics').read().decode())"

# Ou directement dans le navigateur
# http://localhost:8000/metrics
```

### Métriques disponibles

| Métrique | Type | Description |
|---|---|---|
| `pipeline_runs_total` | Counter | Nombre d'exécutions réussies par asset |
| `pipeline_failures_total` | Counter | Nombre d'échecs par asset |
| `pipeline_duration_seconds` | Histogram | Durée d'exécution par asset |

### Vérifier que Prometheus scrape bien Dagster

1. Ouvrir **http://localhost:9091**
2. Aller dans **Status** → **Targets**
3. `dagster:8000` doit être en statut **UP** ✅

---

## Grafana Dashboards

### Configuration initiale

1. Ouvrir **http://localhost:3001** (admin / admin)
2. Aller dans **Connections** → **Data sources** → **Add data source**
3. Choisir **Prometheus**
4. URL : `http://prometheus:9090`
5. Cliquer **Save & test** → doit afficher ✅

### Dashboard "Pipeline Météo"

Le dashboard contient 3 panels :

| Panel | Type | Requête PromQL |
|---|---|---|
| **Runs par asset** | Bar chart | `pipeline_runs_total` |
| **Failures par asset** | Gauge (rouge si > 0) | `pipeline_failures_total` |
| **Durée d'exécution par asset** | Bar chart | `pipeline_duration_seconds_sum` (Type: Instant) |

### Interprétation des résultats

- **extract** est toujours le plus lent (~1-2s par run) car il fait un appel réseau à l'API externe
- **transform** est ultra rapide (~2ms) car pandas traite les données en mémoire
- **load / elt_load_raw** sont rapides (~50-100ms) car l'insertion PostgreSQL est locale
- Les **failures** sur `extract` sont normales lors de tests de connectivité réseau

---

##  Comment tout s'assemble

```
docker compose up
      ↓
Dagster démarre → lit definitions.py
      ↓
definitions.py enregistre : assets + jobs + schedules + sensors + resources
      ↓
Schedule 6h00 OU Sensor détecte changement de température ≥ 2°C
      ↓
etl_job se déclenche
      ↓
raw_weather_data  →  API open-meteo  →  JSON 168 valeurs
      ↓
transformed_weather_data  →  pandas dropna()  →  DataFrame propre
      ↓
load_clean_data  →  SQLAlchemy  →  PostgreSQL table weather_clean
      ↓
metrics.py  →  compteurs Prometheus mis à jour
      ↓
Prometheus scrape :8000 toutes les 5s
      ↓
Grafana affiche les dashboards en temps réel
```

---

##  Auteurs

Projet réalisé en binôme dans le cadre d'un cours de Data Processing.
Rayelen Guesmi
Tharshan Sivapalan