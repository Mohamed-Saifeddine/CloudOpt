# ADR-0001 : plateforme ML locale de CloudOpt

**Statut :** Accepté  
**Date :** 13 décembre 2026

## Contexte

CloudOpt doit préparer des expériences prédictives reproductibles sans lancer immédiatement l'entraînement. Les données sont volumineuses, la séparation est temporelle et les artefacts doivent rester locaux et traçables.

## Décision

- Spark MLlib prépare et entraîne les modèles sur les Parquet Gold.
- MLflow suit les paramètres, métriques et modèles.
- PostgreSQL stocke les métadonnées MLflow.
- MinIO stocke les artefacts MLflow dans `cloudopt-mlflow`.
- Docker Compose fournit l'environnement local.
- Les scripts d'entraînement restent séparés du preprocessing et ne sont jamais appelés par la CI.

## Alternatives considérées

| Option | Complexité | Avantage | Limite |
|---|---:|---|---|
| Fichiers locaux uniquement | faible | démarrage rapide | suivi fragile et peu collaboratif |
| MLflow + SQLite | moyenne | simple | concurrence et évolution limitées |
| MLflow + PostgreSQL + MinIO | moyenne | architecture reproductible et proche d'une plateforme réelle | davantage de services |

## Conséquences

- L'entraînement futur pourra être suivi sans modifier les pipelines Silver/Gold.
- Les secrets locaux sont fournis par `.env`, jamais intégrés au code.
- La CI valide uniquement la syntaxe, les contrats et les données synthétiques.
- Le test chronologique reste isolé jusqu'à l'évaluation finale.
