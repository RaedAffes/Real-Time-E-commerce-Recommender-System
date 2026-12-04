FROM apache/superset:3.1.0

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.9 sqlalchemy-trino==0.5.0 trino==0.330.0
USER superset
