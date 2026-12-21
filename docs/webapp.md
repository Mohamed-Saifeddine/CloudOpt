# Site web CloudOpt

Un site React, à côté de Grafana et Superset, qui présente la plateforme et montre le
traitement en temps réel : http://localhost:8090.

```bash
docker compose --profile viz up -d webapp      # construit l'image au premier lancement
```

| Page | Contenu | Données |
|---|---|---|
| Accueil | chiffres clés, architecture batch et temps réel, état des outils | `gold.usage_cube`, rapports `reports/validation`, registre MLflow |
| Analyse Gold | rapport interactif : filtres (CPU ou mémoire, jours, domaine, machine), KPI avec mini-graphes par jour, série horaire avec zoom, jours, profil horaire, carte de chaleur jour × heure, domaines et machines. Un clic sur un visuel filtre tous les autres ; le filtre est dans l'adresse de la page | `gold.fact_usage_hourly` (`/api/gold/explore`) |
| Temps réel | chaîne animée Machines → Kafka → Spark → modèle → PostgreSQL → alertes, débit, retard de Spark, durée des batches, latence, précision et rappel glissants, dernières mesures et alertes, suivi d'une machine | `live.*`, mis à jour toutes les 2 s par WebSocket |
| Modèle | explorateur de seuil (curseur : précision, rappel, F1, fausses alertes et point sur la courbe précision-rappel, recalculés depuis l'histogramme des scores de validation du champion), champion, candidats comparés, évaluation sur le test, importance des features, seuil d'exploitation, parité du streaming | `reports/ml`, `reports/streaming`, registre MLflow |
| Pipeline | couches et volumes, porte qualité, dernière construction Gold, runs Airflow, CI | `reports/validation`, `reports/airflow`, `reports/ci` |

Chaque page renvoie vers l'outil qui porte le détail (Grafana, Superset, MLflow, Airflow,
Kafka UI, MinIO). Thème clair ou sombre : bouton en bas de la barre latérale, retenu par le
navigateur. Le thème clair passe mieux au projecteur.

## Architecture

```
navigateur ── HTTP / WebSocket ──> webapp (FastAPI + build React) ──> PostgreSQL (gold, live)
                                                                 ├──> reports/ (lecture seule)
                                                                 └──> MLflow (registre)
```

- `webapp/frontend` : React 19 + Vite, React Router, Recharts, polices IBM Plex embarquées
  (aucune ressource externe).
- `webapp/api/main.py` : FastAPI. `/api/overview`, `/api/gold`, `/api/model`,
  `/api/pipeline`, `/api/services`, `/api/live` et le WebSocket `/ws/live`. Il sert aussi le
  build React.
- `webapp/Dockerfile` : construit le front avec Node 22, puis une image Python 3.12 qui sert
  le tout sur le port 8000 (publié sur 8090, `WEBAPP_PORT`).

La page Temps réel lit `live.kafka_progress`, que `06c_stream_predict.py` remplit à chaque
micro-batch à partir du rapport de progression de Spark : offsets écrits dans Kafka, offsets
lus par Spark, retard, débit d'arrivée et de traitement. Pour voir le flux, lancer le
streaming puis le rejeu (`docs/streaming.md`).

## Développement

```bash
cd webapp/frontend && npm install && npm run dev    # http://localhost:5173, proxy vers l'API sur :8090
```
