#!/usr/bin/env bash
# One-shot Superset setup: metadata schema, admin user, roles.
set -euo pipefail
superset db upgrade
superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER}" --password "${SUPERSET_ADMIN_PASSWORD}" \
  --firstname Admin --lastname CloudOpt --email admin@cloudopt.local || true
superset init
