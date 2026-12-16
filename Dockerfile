FROM apache/airflow:2.11.0-python3.11
USER root
# Отдельная среда для dbt и скриптов пайплайна: не конфликтует с зависимостями Airflow.
COPY requirements.txt /tmp/pipeline-requirements.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/python -m pip install --no-cache-dir -r /tmp/pipeline-requirements.txt
RUN mkdir -p /var/dbt/target /var/dbt/logs && chown -R airflow:root /var/dbt
ENV DBT_PROFILES_DIR=/app/dbt DBT_SEND_ANONYMOUS_USAGE_STATS=false PYTHONUNBUFFERED=1
USER airflow
