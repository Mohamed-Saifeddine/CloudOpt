# Couche Bronze (Delta)

La couche Bronze garde le trace Alibaba tel quel, en Delta dans MinIO. Aucune ligne
n'est filtrée, dédupliquée ni corrigée : ce travail revient à Silver, après les
contrôles Great Expectations (phase 3).

## 1. Obtenir les données

Le dépôt ne contient pas les données ; `scripts/download_alibaba_trace.py` les
télécharge depuis l'URL officielle (celle de `fetchData.sh` du dépôt
[alibaba/clusterdata](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-v2018))
et vérifie les sommes SHA-256 publiées dans `trace_2018.md`.

```bash
# Archives déjà présentes dans data/raw : vérification seule
python scripts/download_alibaba_trace.py --verify-only

# Téléchargement de machine_meta et machine_usage (1,7 Go), vérification, extraction
python scripts/download_alibaba_trace.py --extract
```

- Un téléchargement interrompu reprend là où il s'est arrêté.
- Une archive dont la somme ne correspond pas est renommée en `.bad` et le script
  sort avec le code 1.
- Les sommes vérifiées sont écrites dans `data/raw/download_manifest.json`, repris
  ensuite dans le rapport d'ingestion.
- `--tables all` prend les 6 tables (98 Go compressés).

## 2. Ingestion Bronze

```bash
docker compose exec notebook python src/pipelines/bronze_ingest.py
```

| Source | Table Delta |
|---|---|
| `data/raw/extracted/machine_meta.csv` | `s3a://cloudopt-bronze/machine_meta` |
| `data/raw/extracted/machine_usage.csv` | `s3a://cloudopt-bronze/machine_usage` |

Colonnes : celles de `cloudopt.schemas`, puis

| Colonne | Contenu |
|---|---|
| `_corrupt_record` | la ligne brute si Spark n'a pas pu la lire avec le schéma, sinon NULL |
| `_ingested_at` | heure UTC de l'exécution (même valeur pour toute l'exécution) |
| `_source` | `alibaba_cluster_trace_v2018/<table>` |
| `_source_file` | chemin du fichier CSV d'origine |
| `_ingest_run_id` | identifiant de l'exécution, aussi écrit dans le commit Delta (`userMetadata`) |

Options utiles : `--tables machine_meta`, `--mode append`, `--bronze-root /chemin/local`
(ou la variable `CLOUDOPT_BRONZE_ROOT`).

Par défaut le script recharge la table (`overwrite`). Delta garde les versions
précédentes :

```sql
DESCRIBE HISTORY delta.`s3a://cloudopt-bronze/machine_usage`;
SELECT count(*) FROM delta.`s3a://cloudopt-bronze/machine_usage` VERSION AS OF 0;
```

## 3. Rapport

`reports/validation/02_bronze_ingestion.json` donne, pour chaque table, le nombre de
lignes relu dans Delta, les lignes corrompues, les `machine_id` NULL, la version
Delta et les sommes SHA-256 du téléchargement. Valeurs attendues sur le trace
complet : 246 934 820 lignes pour `machine_usage`.

## 4. Tests

```bash
pytest tests/test_bronze_ingest.py tests/test_download_trace.py
```

Les tests Spark n'ont pas besoin de Delta ni de MinIO ; ils sont ignorés si Java
n'est pas installé.
