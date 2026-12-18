"""ДЗ2–ДЗ3: пакетная загрузка операций цифрового банка  CSV -> STG -> ODS (+ SCD2) -> витрина DM.

Один DagRun = один пакет. batch_id берётся из параметра запуска
(Trigger DAG w/ config: {"batch_id": "2026-12-02"}), а если он пуст — из logical
date (ds), например `airflow dags trigger bank_pipeline -e 2026-12-02`.

Расписания нет (schedule=None): входные пакеты зафиксированы в sample_data, и
проверяющий запускает их явно и по порядку. В проде здесь было бы @daily,
batch_id = ds, а max_active_runs=1 сохранял бы порядок применения пакетов.

    ensure_schema
        -> [load_stg_clients, load_stg_transactions]
        -> dq_stg                 (критическое нарушение -> failed, дальше не идём)
        -> dbt_snapshot_clients   (SCD2)
        -> dbt_run_ods            (инкремент ODS)
        -> dbt_test               (тесты ODS и SCD2)
        -> dbt_run_dm             (ДЗ3: витрина dm_client_day, dm_segment_day — инкремент по дням)
        -> dbt_test_dm            (ДЗ3: ключи витрины, сверка с ODS и с деталями)
        -> log_layer_counts       (размеры слоёв в meta.load_log)
"""
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

HOME = os.environ.get("PIPELINE_HOME", "/app")
PY = os.environ.get("PIPELINE_PYTHON", "/opt/dbt-venv/bin/python")
DBT = os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")
DBT_ARGS = f'--project-dir "{HOME}/dbt" --profiles-dir "{HOME}/dbt"'

with DAG(
    dag_id="bank_pipeline",
    description="CSV пакеты -> STG -> ODS, SCD2 клиентов -> витрина DM, проверки качества",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,  # пакеты применяются последовательно
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30),
                  "execution_timeout": timedelta(minutes=15)},
    params={"batch_id": Param(None, type=["null", "string"],
                              description="YYYY-MM-DD; пусто = logical date")},
    tags=["hse", "de", "hw2", "hw3", "dbt", "scd2"],
    doc_md=__doc__,
) as dag:
    env = {
        "BATCH_ID": "{{ params.batch_id or ds }}",
        "RUN_ID": "{{ run_id }}",
    }

    def bash(task_id: str, cmd: str, **kw) -> BashOperator:
        # append_env: сохраняем POSTGRES_* из окружения воркера (секреты не в DAG)
        return BashOperator(task_id=task_id, bash_command=cmd, env=env, append_env=True, **kw)

    ensure_schema = bash("ensure_schema", f'"{PY}" "{HOME}/scripts/ensure_schema.py"')

    load_clients = bash(
        "load_stg_clients",
        f'"{PY}" "{HOME}/scripts/load_stg.py" clients "$BATCH_ID" --run-id "$RUN_ID"')
    load_txns = bash(
        "load_stg_transactions",
        f'"{PY}" "{HOME}/scripts/load_stg.py" transactions "$BATCH_ID" --run-id "$RUN_ID"')

    # Проверки данных не лечатся повтором — retries=0, чтобы сразу видеть failed.
    dq_stg = bash("dq_stg", f'"{PY}" "{HOME}/scripts/dq_stg.py" "$BATCH_ID" --run-id "$RUN_ID"',
                  retries=0)

    vars_arg = "--vars \"{batch_id: '$BATCH_ID'}\""
    dbt_snapshot = bash("dbt_snapshot_clients", f'"{DBT}" snapshot {DBT_ARGS} {vars_arg}')
    dbt_run = bash("dbt_run_ods", f'"{DBT}" run --select ods {DBT_ARGS} {vars_arg}')
    # cautious: только тесты, все родители которых выбраны (сверки с витриной — в dbt_test_dm)
    dbt_test = bash("dbt_test",
                    f'"{DBT}" test --select ods clients_scd2 --indirect-selection cautious {DBT_ARGS} {vars_arg}',
                    retries=0)
    dbt_run_dm = bash("dbt_run_dm", f'"{DBT}" run --select dm {DBT_ARGS} {vars_arg}')
    dbt_test_dm = bash("dbt_test_dm", f'"{DBT}" test --select dm {DBT_ARGS} {vars_arg}', retries=0)

    log_counts = bash(
        "log_layer_counts",
        f'"{PY}" "{HOME}/scripts/log_layer_counts.py" "$BATCH_ID" --run-id "$RUN_ID"')

    ensure_schema >> [load_clients, load_txns] >> dq_stg >> dbt_snapshot >> dbt_run >> dbt_test
    dbt_test >> dbt_run_dm >> dbt_test_dm >> log_counts
