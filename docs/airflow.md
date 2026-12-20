# Orchestration Airflow : `cloudopt_pipeline`

```
bronze_ingest -> build_silver -> check_silver_quality -> build_gold -> load_gold_postgres
    -> prepare_training_sample -> train_compare_models -> evaluate_test -> promote_champion
```

Le DAG (`airflow/dags/cloudopt_pipeline.py`) enchaîne les scripts de `src/pipelines` déjà
utilisés à la main. Airflow ne fait qu'orchestrer : chaque tâche est un `DockerOperator` qui
lance un conteneur neuf de l'image CloudOpt (`cloudopt/spark`), sur le réseau Compose, avec le
dépôt monté sur `/workspace`. C'est exactement l'environnement de
`docker compose exec notebook python ...` : même image, mêmes jars, mêmes variables, sans
installer Spark ni Java dans l'image Airflow.

## Choix

| Point | Choix | Pourquoi |
|---|---|---|
| Exécution | `DockerOperator` + socket Docker | une seule image pour le notebook, les tâches et le streaming ; pas de dépendances Spark dans Airflow |
| Mémoire | `max_active_tasks=1`, `max_active_runs=1`, `mem_limit=8g` | chaque job Spark prend l'essentiel des 12 Go de Docker |
| Porte qualité | `check_silver_quality` sort avec le code 1 si une règle critique échoue | rien en aval ne s'exécute (Gold ne se construit pas sur un Silver invalide) |
| Étapes activables | paramètres `run_bronze`, `run_silver`, `run_quality`, `run_gold`, `run_load_postgres`, `run_ml`, `run_promotion` | une étape désactivée sort avec le code 99 : tâche *skipped*, les suivantes tournent (`trigger_rule=none_failed`) |
| Bronze | désactivé par défaut | il faut le trace brut dans `data/raw` (`scripts/download_alibaba_trace.py`) |
| ML | paramètre `round` (défaut `r2`) | `05a`, `05`, `05b --if-needed`, puis `05c` qui ne donne `@champion` au modèle du tour que s'il bat le champion en validation |
| Planification | `schedule=None` | le trace est un jeu fixe : déclenchement manuel ou par l'API |
| Secrets | `private_environment` | les mots de passe MinIO et PostgreSQL ne s'affichent pas dans l'interface |
| Reprise | `retries=1`, scripts idempotents | `04 --resume`, `05` saute les candidats déjà faits, `05b --if-needed` ne réévalue pas le test |

## Lancer

```bash
docker compose --profile batch up -d airflow-apiserver airflow-scheduler airflow-dag-processor
# http://localhost:8080 (AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD), DAG « cloudopt_pipeline »
```

Le DAG est en pause à sa création : l'activer, puis **Trigger** avec ses paramètres. En ligne de
commande :

```bash
docker compose exec airflow-scheduler airflow dags unpause cloudopt_pipeline
docker compose exec airflow-scheduler airflow dags trigger cloudopt_pipeline \
  --conf '{"run_silver": false, "run_gold": false, "run_ml": false}'
```

Le scheduler a besoin du chemin du dépôt sur l'hôte pour monter `/workspace` dans les
conteneurs de tâche : `docker-compose.yml` le passe dans `CLOUDOPT_HOST_PROJECT_DIR` (le dossier
où l'on lance `docker compose`, ou la valeur de `.env`).

## Tests

`tests/test_airflow_dag.py` (job CI `airflow-dag`) charge le DAG avec Airflow 3.4.1, vérifie
qu'il n'a pas d'erreur d'import, l'ordre des neuf tâches, une tâche à la fois, la règle
`none_failed` et que chaque commande nomme un script existant.
