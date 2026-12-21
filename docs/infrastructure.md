# Infrastructure Docker de CloudOpt

## Démarrage

```bash
cp .env.example .env        # puis changer tous les mots de passe
docker compose up -d        # cœur : MinIO, PostgreSQL, MLflow, JupyterLab
docker compose --profile batch up -d    # + cluster Spark, Airflow
docker compose --profile stream up -d   # + cluster Spark, Kafka, Kafka Connect (Debezium), Kafka UI
docker compose --profile viz up -d      # + Superset, Grafana
docker compose --profile "*" up -d      # tout (environ 5 Go de RAM au repos, prévoir 10 Go pour Docker)
./scripts/check_services.sh             # état HTTP de chaque interface
```

Le premier `up` construit quatre images locales (`cloudopt/spark`, `cloudopt/mlflow`,
`cloudopt/kafka-connect`, `cloudopt/superset`), compter 5 à 10 minutes.

## Services et interfaces

| Service | Profil | URL sur l'hôte | Identifiants (.env) |
|---|---|---|---|
| JupyterLab | cœur | http://localhost:8888 | `JUPYTER_TOKEN` |
| MinIO API / console | cœur | http://localhost:9100 / http://localhost:9101 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL | cœur | localhost:5433 | un rôle par base : airflow, mlflow, superset, cloudopt |
| MLflow | cœur | http://localhost:5001 (5000 est pris par AirPlay sur macOS) | aucun |
| Spark master / worker | batch, stream | http://localhost:8081 / http://localhost:8082, `spark://localhost:7077` | aucun |
| Airflow | batch | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Kafka (KRaft) | stream | `kafka:9092` dans Docker, `localhost:29092` depuis l'hôte | aucun |
| Kafka Connect + Debezium | stream | http://localhost:8083 | aucun |
| Kafka UI | stream | http://localhost:8085 | aucun |
| Superset | viz | http://localhost:8088 | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| Grafana | viz | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |
| Site CloudOpt (React + API) | viz | http://localhost:8090 | aucun (`docs/webapp.md`) |

Chaque port se change dans `.env` (`JUPYTER_PORT`, `POSTGRES_PORT`, `MLFLOW_HOST_PORT`, `AIRFLOW_PORT`…).

Si un volume `postgres-data` existe déjà d'une ancienne version (une seule base mlflow),
le script d'initialisation ne s'exécute pas : supprimer le volume avec
`docker volume rm cloudopt_postgres-data` (les runs MLflow existants sont perdus).

## Versions épinglées

| Composant | Version | Remarque |
|---|---|---|
| PySpark | 4.2.0 | Hadoop 3.5.0 embarqué |
| Delta Lake | 4.5.0 (`delta-spark_4.2_2.13`) | supporte Spark 4.1, 4.2 et 4.3 ; utiliser l'artefact `_4.2` |
| hadoop-aws | 3.5.0 | doit égaler la version Hadoop de Spark ; SDK AWS v2 2.35.4 |
| Java | Temurin 21.0.13 | copié depuis `eclipse-temurin:21.0.13_9-jre-noble` |
| Python | 3.12.16 | `python:3.12.16-slim` |
| MinIO | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | voir ci-dessous |
| PostgreSQL | 17.12 | `wal_level=logical` pour Debezium |
| Kafka | 4.4.0 (`apache/kafka`) | mode KRaft, un nœud broker + contrôleur |
| Debezium | 3.8.0.Final | construit pour Kafka 4.4.0 |
| Airflow | 3.4.1 (Python 3.12) | LocalExecutor, auth FAB |
| MLflow | 3.18.2 | métadonnées dans PostgreSQL, artefacts dans `s3://cloudopt-mlflow` |
| Superset | 6.1.0 | + psycopg2 |
| Grafana | 13.4.0 | source PostgreSQL `cloudopt` provisionnée |
| Kafka UI | kafbat 1.5.1 | |

### MinIO

MinIO a retiré l'image `minio/minio` de Docker Hub en 2025 et archivé l'édition
communautaire en 2026 : `docker pull minio/minio` échoue. Le projet utilise
`pgsty/minio`, une build communautaire maintenue du même serveur (AGPLv3) qui garde
la console complète. L'alternative officielle figée est
`quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z`, sans mises à jour.

### Debezium

Debezium ne publie plus ses images sur Docker Hub (seulement quay.io). L'image
`kafka-connect` est donc construite depuis `apache/kafka:4.4.0` avec l'archive du
connecteur PostgreSQL de Maven Central, dont la somme SHA-1 est vérifiée.

## Spark, Delta et MinIO

L'image `cloudopt/spark` contient les jars Delta et S3A (résolus à la construction
par `docker/spark/install_jars.py`, sans doublon avec ceux de PySpark), et
`docker/spark/spark-defaults.conf` active Delta et pointe `s3a://` sur
`http://minio:9000`. Toute session Spark créée dans un conteneur peut donc écrire :

```python
df.write.format("delta").save("s3a://cloudopt-bronze/machine_usage")
```

Vérification :

```bash
docker compose exec notebook python scripts/smoke_test_lakehouse.py                       # mode local
docker compose exec notebook python scripts/smoke_test_lakehouse.py spark://spark-master:7077   # cluster
```

`MINIO_ENDPOINT` vaut `http://minio:9000` dans les conteneurs ; la valeur de `.env`
(`http://127.0.0.1:9100`) ne sert qu'aux scripts lancés sur l'hôte.
