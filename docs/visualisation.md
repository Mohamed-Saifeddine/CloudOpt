# Visualisation Gold : Superset et Grafana (phase 4)

Les deux outils lisent les tables chargées par `04b_load_gold_postgres.py` dans la base
`cloudopt`, schéma `gold` : `fact_usage_hourly` (machine x heure de trace) et `usage_cube`
(7 grains, colonne `grain`).

```bash
docker compose --profile viz up -d
docker compose exec -T superset python - < docker/superset/cloudopt_dashboards.py
```

| Outil | URL | Identifiant | Mot de passe |
|---|---|---|---|
| Grafana | http://localhost:3000/d/cloudopt-gold | `GRAFANA_ADMIN_USER` | `GRAFANA_ADMIN_PASSWORD` (`.env`) |
| Superset | http://localhost:8088/superset/dashboard/cloudopt-gold/ | `SUPERSET_ADMIN_USER` | `SUPERSET_ADMIN_PASSWORD` (`.env`) |

## Grafana

Le tableau de bord est provisionné depuis
`docker/grafana/provisioning/dashboards/json/cloudopt_gold.json` (dossier « CloudOpt »),
avec la source `CloudOpt PostgreSQL` déjà provisionnée. Grafana relit le dossier toutes les
30 s. Le provider (`dashboards/cloudopt.yml`) n'est lu qu'au démarrage : après l'avoir ajouté,
`docker compose --profile viz up -d grafana` ou `docker compose restart grafana`.

La trace n'a que des temps relatifs : `hour_ts` part du 1970-01-01 00:00 UTC (jour 0). La plage
par défaut est 1970-01-01 à 1970-01-09.

- Vue d'ensemble (grain `all` du cube) : mesures, machines, CPU et mémoire moyens et p95,
  taux de surcharge (mesures >= 80 %).
- Par heure de trace, filtrable par domaine de panne : CPU et mémoire (moyenne pondérée par
  `measure_count`, p95 horaire moyen des machines, p95 des p95), taux de surcharge, nombre de
  machines dont le p95 horaire dépasse 80 %, CPU p95 des 10 domaines les plus chargés.
- Profil par heure du jour (grain `hour_of_day`).
- Domaines de panne (grain `failure_domain_1`) et top 50 machines (grain `machine`).
- Détail d'une machine : liste « Machine », triée par surcharge CPU.

## Superset

`docker/superset/cloudopt_dashboards.py` crée par l'API REST la base « CloudOpt Gold
(PostgreSQL) », les datasets `gold.fact_usage_hourly` et `gold.usage_cube` avec leurs
métriques, 16 graphiques et le tableau de bord `cloudopt-gold`. Il est idempotent : le relancer
met à jour les mêmes objets.

Métriques du dataset `fact_usage_hourly` : `cpu_moyen`, `mem_moyenne` (pondérées par
`measure_count`), `cpu_p95_machines`, `mem_p95_machines`, `surcharge_cpu`, `surcharge_mem`,
`machines_cpu_saturees`, `machines_mem_saturees`, `machines`. Celles de `usage_cube`
(`cube_*`) lisent la ligne du groupe : filtrer toujours sur un seul `grain`.

Ne pas créer de vue SQL sur `gold.fact_usage_hourly` ou `gold.usage_cube` : `04b` fait
`DROP TABLE` à chaque chargement et échouerait. Utiliser un dataset virtuel Superset.
