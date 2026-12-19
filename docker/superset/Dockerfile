# Superset with the PostgreSQL driver, which the official image no longer ships.
FROM apache/superset:6.1.0

USER root
RUN uv pip install --no-cache --python /app/.venv/bin/python "psycopg2-binary==2.9.13"
USER superset
