# Intégration continue (GitHub Actions)

`.github/workflows/quality.yml` tourne à chaque push et pull request sur `main` (et à la
main, `workflow_dispatch`). Aucun job ne lit le vrai trace ni ne démarre la pile Docker :
tout tourne sur de petites données synthétiques, en quelques minutes.

| Job | Contenu |
|---|---|
| `static` | `compileall` ; `ruff` (erreurs de syntaxe, noms indéfinis, imports et variables inutilisés) ; `scripts/validate_contracts.py` (contrats YAML et `config/modeling.yaml`, dont l'interdiction des features `future_*`/`will_*`) ; notebooks, suites Great Expectations et tableaux de bord Grafana (JSON valide, identifiants de panneaux uniques) ; `docker compose --profile "*" config` avec `.env.example` |
| `tests` | Python 3.12, Java 21, PySpark 4.2.0, Great Expectations 1.25 ; `pytest` complet (Bronze, Silver, qualité GX, Gold, features, fuite de cible, splits, baselines, ML, streaming) ; rapport JUnit en artefact |
| `airflow-dag` | Airflow 3.4.1 avec ses contraintes officielles + provider Docker ; `tests/test_airflow_dag.py` : import sans erreur, ordre des 9 tâches, une tâche à la fois, règle `none_failed`, scripts existants |

Les jobs d'une même branche s'annulent quand un nouveau push arrive (`concurrency`), et le
workflow n'a que la permission `contents: read`.

## Lancer les mêmes contrôles en local

```bash
.venv/bin/ruff check --select E9,F63,F7,F82,F401,F811,F841 --target-version py312 src scripts tests airflow reports
.venv/bin/python scripts/validate_contracts.py
.venv/bin/python -m pytest -q
docker run --rm -v "$PWD":/repo -w /repo --entrypoint bash apache/airflow:3.4.1-python3.12 -c \
  "pip install -q pytest && airflow db migrate >/dev/null && python -m pytest -q tests/test_airflow_dag.py --noconftest"
```
