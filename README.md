# ДЗ2. Хранилище и оркестрация пайплайна в Apache Airflow

Пакетный пайплайн для синтетического цифрового банка: CSV-пакеты карточных операций и
справочника клиентов → **STG** (сырые данные) → **ODS** (очищенные, типизированные,
одна строка на сущность) + **SCD2-история клиентов**. Оркестрация в Airflow, преобразования
в dbt, проверки качества на двух уровнях.

| Критерий ДЗ | Где реализовано |
|---|---|
| DAG и декомпозиция | [`dags/bank_pipeline.py`](dags/bank_pipeline.py): 8 задач, загрузка отделена от преобразований |
| Проект слоёв | раздел [Слои хранилища](#слои-хранилища) |
| Перенос между слоями | `load_stg.py` (источник → STG), dbt (STG → ODS), всё запускает DAG |
| **Инкрементальная загрузка** | раздел [Способ загрузки](#способ-загрузки-инкремент) |
| Повторный запуск | раздел [Повторный запуск](#повторный-запуск) и [`evidence/`](evidence) |
| Воспроизводимость | Docker Compose, `.env.example`, раздел [Запуск](#запуск) |
| Проверки качества | раздел [Проверки качества](#проверки-качества) |
| Доп.: SCD2 | `dbt/snapshots/clients_scd2.sql` |
| Доп.: dbt | `dbt/`: source/ref, incremental + view + snapshot, запуск из DAG |

## Задача и связь с ДЗ1

ДЗ1 не было сдано, поэтому, как разрешает условие, сделан самостоятельный небольшой
пайплайн, который закрывает требования ДЗ2. Он же будет основой для ДЗ3 (витрина и дашборд строятся
поверх ODS).

**Источник.** Синтетические данные цифрового банка (без персональных данных), генератор
[`scripts/generate_data.py`](scripts/generate_data.py) с фиксированным seed. Входные
пакеты зафиксированы в репозитории: `sample_data/batches/<batch_id>/`.

| Пакет | clients.csv | transactions.csv | Что внутри |
|---|---:|---:|---|
| `2026-12-01` | 200 | 598 | начальная загрузка: все клиенты, операции дня |
| `2026-12-02` | 20 | 723 | 15 изменений клиентов + 5 новых; новые операции; 80 смен статуса операций прошлого дня; 10 опоздавших операций; 5 точных дублей строк |
| `2026-12-03` | 20 | 663 | то же для следующего дня |
| `2026-12-04` | 0 | 4 | **намеренно плохой пакет** для демонстрации проверок качества |

Перегенерировать данные: `python3 scripts/generate_data.py` (только стандартная библиотека),
плохой пакет: `python3 scripts/generate_data.py --bad 2026-12-04`.

## Архитектура

```mermaid
flowchart LR
    subgraph src[Источник]
        F1[batches/&lt;batch_id&gt;/clients.csv]
        F2[batches/&lt;batch_id&gt;/transactions.csv]
    end
    subgraph stg[STG · сырой слой]
        S1[(stg.clients_raw)]
        S2[(stg.transactions_raw)]
    end
    subgraph ods[ODS · очищенный слой]
        O1[(ods.clients_scd2<br/>SCD2-история)]
        O2[[ods.ods_clients_current<br/>view]]
        O3[(ods.ods_transactions<br/>incremental)]
    end
    M[(meta.load_log<br/>meta.dq_results)]
    F1 -->|load_stg_clients| S1
    F2 -->|load_stg_transactions| S2
    S1 & S2 -->|dq_stg| M
    S1 -->|dbt snapshot| O1 --> O2
    S2 -->|dbt run| O3
    O3 -. relationships .-> O2
    O3 -->|log_layer_counts| M
```

### DAG `bank_pipeline`

```
ensure_schema ─┬─ load_stg_clients ──────┬─ dq_stg ─ dbt_snapshot_clients ─ dbt_run_ods ─ dbt_test ─ log_layer_counts
               └─ load_stg_transactions ─┘
```

| Задача | Что делает |
|---|---|
| `ensure_schema` | создаёт схемы и таблицы STG/META, если их нет (идемпотентно) |
| `load_stg_clients`, `load_stg_transactions` | Extract + Load: CSV пакета → STG. В одной транзакции `delete where batch_id` + `COPY` |
| `dq_stg` | проверки качества пакета в STG. Критическое нарушение → задача **failed**, дальше не идём |
| `dbt_snapshot_clients` | SCD2-история клиентов (`dbt snapshot`) |
| `dbt_run_ods` | инкрементальная модель операций + view актуальных клиентов (`dbt run --select ods`) |
| `dbt_test` | 20 dbt-тестов ODS и SCD2 |
| `log_layer_counts` | пишет размеры слоёв в `meta.load_log`; запись `layer='ods'` означает, что пакет обработан полностью |

Один запуск DAG = один пакет. `batch_id` = параметр запуска `{"batch_id": "YYYY-MM-DD"}`,
а если он пуст — logical date (`ds`). Расписания нет: входные пакеты зафиксированы, и
проверяющий запускает их явно. В проде было бы `@daily` и `batch_id = ds`;
`max_active_runs=1` сохраняет порядок применения пакетов. Подключение к Postgres задаётся
только переменными окружения (`POSTGRES_*` из `.env`), в DAG и коде секретов нет.

## Слои хранилища

### STG: сырые данные (схема `stg`)

Назначение: сохранить вход как есть, чтобы любой пакет можно было переобработать или
разобрать. Все бизнес-поля `text`: ошибки формата ловят проверки, а не загрузчик.

| Таблица | Поля | Ключ / гранулярность | Обновление |
|---|---|---|---|
| `stg.transactions_raw` | `txn_id, client_id, amount, currency, mcc, status, event_ts, updated_at` (text); `batch_id date`, `source_file text`, `loaded_at timestamptz` | строка файла пакета; одна операция может встречаться много раз (смена статуса, дубли). Технический ключ — `batch_id` + строка | пакеты накапливаются (append по пакетам); повтор пакета заменяет только его строки: `delete where batch_id = X` + insert в одной транзакции |
| `stg.clients_raw` | `client_id, segment, city, tariff, status, updated_at` (text); `batch_id`, `source_file`, `loaded_at` | строка файла пакета = версия клиента | так же, как выше |

### ODS: очищенные и типизированные данные (схема `ods`)

| Объект | Поля и типы | Ключ / гранулярность | Обновление |
|---|---|---|---|
| `ods.ods_transactions` (table, dbt incremental) | `txn_id text`, `client_id text`, `amount_mxn numeric(14,2)`, `currency text`, `mcc int`, `status text`, `event_ts timestamp`, `event_date date`, `updated_at timestamp`, `source_batch_id date`, `first_batch_id date`, `is_late_arrival bool`, `ods_loaded_at timestamptz` | **PK `txn_id`**; одна строка на операцию в последнем известном состоянии | инкремент по пакетам, `delete+insert` по `txn_id` (см. ниже) |
| `ods.clients_scd2` (dbt snapshot) | `client_id`, `segment`, `city`, `tariff`, `status`, `updated_at timestamp`, `source_batch_id`, `dbt_scd_id`, `dbt_valid_from`, `dbt_valid_to`, `dbt_updated_at` | **бизнес-ключ `client_id`**, версия на интервал `[dbt_valid_from, dbt_valid_to)`; суррогатный ключ версии `dbt_scd_id` | SCD2, `strategy=timestamp` по `updated_at` |
| `ods.ods_clients_current` (view) | актуальные атрибуты клиента + `valid_from` | `client_id`, одна строка на клиента | view над SCD2 (`dbt_valid_to is null`) |

Правила очистки при переходе STG → ODS: обрезка пробелов в ключах, приведение типов
(`numeric`, `int`, `timestamp`), нормализация регистра (`status`, `segment`, `tariff` в
нижнем, `currency` в верхнем), схлопывание точных дублей и нескольких версий операции
внутри пакета (последняя по `updated_at`).

### META: служебный слой (схема `meta`)

* `meta.load_log`: журнал загрузок по пакетам и слоям (строки, run_id). Это **хранение
  прогресса**: по записи `layer='ods'` видно, какие пакеты обработаны полностью.
* `meta.dq_results`: результат каждой проверки качества для каждого пакета.

Слой витрин (DM) в ДЗ2 не создаётся, он будет в ДЗ3.

## Способ загрузки: инкремент

Инкремент реализован в **ODS** (`dbt/models/ods/ods_transactions.sql`). STG при этом
накапливает исходные пакеты.

* **Граница отбора**: пакет `batch_id` (передаётся из DAG в dbt через `--vars`). Обычный
  запуск читает из STG только строки текущего пакета.
* **Ключ**: `txn_id`. Внутри пакета остаётся последняя версия операции (по `updated_at`),
  затем только строки, **новее** уже лежащих в ODS (`updated_at` больше, или это та же
  версия того же пакета при повторе). Применение: `delete+insert` по `txn_id`. Изменённые
  операции заменяются, новые добавляются, остальные не трогаются.
* **Обновления**: смена статуса `authorized → settled/reversed` приходит новой строкой с тем же
  `txn_id` и большим `updated_at` и заменяет версию в ODS. Если пакеты переобработать не по
  порядку, старая версия не перезапишет более новую.
* **Опоздавшие записи**: операция, впервые пришедшая в пакете позже дня события, просто
  добавляется. `first_batch_id` фиксирует пакет первого появления, флаг `is_late_arrival`.
* **Удаления**: источник ничего не удаляет физически. Отмена операции приходит как
  `status = 'reversed'`, закрытие клиента — как `status = 'blocked'` (append-only события).
* **Хранение прогресса**: `meta.load_log`. Пакет, упавший на проверках, остаётся в STG для
  разбора, но макрос `processed_batches` не пускает его в ODS/SCD2 ни при инкременте, ни при
  `--full-refresh`.
* **Проверка корректности инкремента**: после цепочки инкрементальных запусков
  `dbt run --full-refresh` пересобирает ODS из всех успешно обработанных пакетов. Отпечаток
  таблицы (md5 по всем полям) **совпал**: [`evidence/07_full_refresh_equivalence.txt`](evidence/07_full_refresh_equivalence.txt).

Результат по пакетам ([`evidence/06_checks.txt`](evidence/06_checks.txt)):

| После пакета | stg.transactions_raw | ods.ods_transactions (= distinct txn_id) | dbt вставил в ODS | clients_scd2 | клиентов актуально |
|---|---:|---:|---:|---:|---:|
| 2026-12-01 | 598 | 593 | 593 (полная начальная) | 200 | 200 |
| 2026-12-02 | 1 321 | 1 231 | 718 (638 новых + 80 обновлений) | 220 | 205 |
| 2026-12-02 **повтор** | 1 321 | 1 231 | 718 (те же строки заменены) | 220 (+0) | 205 |
| 2026-12-03 | 1 984 | 1 809 | 658 | 240 | 210 |
| 2026-12-04 (плохой) | 1 988 | 1 809 (без изменений) | — (DAG остановлен на `dq_stg`) | 240 | 210 |

## Повторный запуск

Сценарий: пакет `2026-12-02` запускается второй раз на том же входе
(`sample_data/batches/2026-12-02/`, `batch_id = 2026-12-02`).

| | stg.transactions_raw | ods.ods_transactions | distinct txn_id | clients_scd2 | статусы ODS |
|---|---:|---:|---:|---:|---|
| после первого запуска 12-02 | 1 321 | 1 231 | 1 231 | 220 | authorized 392, reversed 15, settled 824 |
| после повтора 12-02 | 1 321 | 1 231 | 1 231 | 220 | authorized 392, reversed 15, settled 824 |

* STG: «удалено прежних строк 723, загружено 723».
* SCD2: `INSERT 0 0`, лишних версий нет.
* ODS: ключ уникален, все dbt-тесты прошли.

Логи: [`evidence/logs/02_batch_2026-12-02.log`](evidence/logs/02_batch_2026-12-02.log),
[`evidence/logs/03_repeat_batch_2026-12-02.log`](evidence/logs/03_repeat_batch_2026-12-02.log).

## Проверки качества

**1. До ODS: `scripts/dq_stg.py`, задача `dq_stg`.** Проверяется пакет в STG. Результаты
пишутся в `meta.dq_results`; любое критическое нарушение → exit 1 → задача **failed**,
dbt не запускается (downstream `upstream_failed`).

| Проверка | Важность |
|---|---|
| `txn_id` и `client_id` не пустые | critical |
| `amount` число и `> 0` | critical |
| `status` ∈ {authorized, settled, reversed} | critical |
| `currency = MXN` | critical |
| `event_ts`, `updated_at` парсятся как timestamp | critical |
| `client_id` операции известен из справочника клиентов (ссылочная целостность) | critical |
| `client_id` клиента не пустой, `segment` ∈ {mass, premium, business} | critical |
| точные дубли строк в файле | warning (ODS их схлопывает) |

**2. После ODS: dbt-тесты, задача `dbt_test` (20 тестов).** `unique`/`not_null` для `txn_id`,
`relationships` операций к актуальным клиентам, `accepted_values` для статуса, валюты и
сегмента, сумма > 0, для SCD2: ровно одна актуальная версия на клиента и непересекающиеся
интервалы действия.

**Обнаружение нарушения.** Пакет `2026-12-04` содержит отрицательную сумму, пустой клиент,
нечисловую сумму, валюту USD и статус `pending`. `dq_stg` нашла 6 критических нарушений,
задача **failed**, остальные задачи `upstream_failed`, ODS не изменился (1 809 строк):
[`evidence/logs/05_bad_batch_2026-12-04.log`](evidence/logs/05_bad_batch_2026-12-04.log),
[`evidence/00_dag_structure_and_runs.txt`](evidence/00_dag_structure_and_runs.txt).

## Дополнительно: SCD2

`dbt/snapshots/clients_scd2.sql`, сущность «клиент», бизнес-ключ `client_id`.
* Источник снапшота — последняя версия каждого клиента среди пакетов не позже текущего.
* `strategy=timestamp`: новая версия появляется, только когда растёт `updated_at`, поэтому
  повтор пакета не создаёт версий.
* **Границы истории задаёт `updated_at` источника** (бизнес-время изменения), а не время
  загрузки.
* Прежняя версия закрывается (`dbt_valid_to` = время изменения), новая открывается с тем же
  значением `dbt_valid_from`. Удалений нет: закрытие клиента приходит как `status = 'blocked'`.
* Тесты: одна актуальная версия на клиента, интервалы не пересекаются.

Пример ([`evidence/06_checks.txt`](evidence/06_checks.txt)):

| client_id | segment | dbt_valid_from | dbt_valid_to | актуальная |
|---|---|---|---|---|
| C00015 | mass | 2026-12-01 00:00:00 | 2026-12-02 21:19:48 | нет |
| C00015 | premium | 2026-12-02 21:19:48 | | да |

После трёх пакетов: 183 клиента с одной версией, 24 с двумя, 3 с тремя.

## Дополнительно: dbt

`dbt/`: `sources.yml` (STG и META как `source`), модели ODS через `ref`, материализации
`incremental` (операции), `view` (актуальные клиенты), `snapshot` (SCD2), макросы,
generic- и singular-тесты. dbt вызывается из DAG тремя задачами (`snapshot`, `run`, `test`)
с `--vars "{batch_id: ...}"`. dbt и скрипты живут в отдельном venv `/opt/dbt-venv` внутри
образа Airflow, чтобы не конфликтовать с его зависимостями.

## Запуск

Нужны Docker и Docker Compose.

```bash
cp .env.example .env
docker compose up -d --build
```

Airflow: http://localhost:18080 (логин и пароль из `.env`: `AIRFLOW_ADMIN_USER` /
`AIRFLOW_ADMIN_PASSWORD`). DAG `bank_pipeline` включён сразу и ждёт ручного запуска.

**Запуск пакетов по порядку.** В UI: *Trigger DAG w/ config* с `{"batch_id": "2026-12-01"}`,
затем `2026-12-02`, `2026-12-03`. Или из CLI:

```bash
docker compose exec airflow-scheduler airflow dags trigger bank_pipeline -c '{"batch_id": "2026-12-01"}'
docker compose exec airflow-scheduler airflow dags trigger bank_pipeline -c '{"batch_id": "2026-12-02"}'
docker compose exec airflow-scheduler airflow dags trigger bank_pipeline -c '{"batch_id": "2026-12-02"}'   # повтор
docker compose exec airflow-scheduler airflow dags trigger bank_pipeline -c '{"batch_id": "2026-12-03"}'
docker compose exec airflow-scheduler airflow dags trigger bank_pipeline -c '{"batch_id": "2026-12-04"}'   # плохой пакет → failed
```

Каждый следующий запуск — после завершения предыдущего (`max_active_runs=1` всё равно
выстроит их в очередь).

**Чтение результата каждого слоя:**

```bash
# все проверки из sql/check_results.sql разом
docker compose exec airflow-scheduler /opt/dbt-venv/bin/python /app/scripts/run_checks.py

# или вручную через psql
docker compose exec dwh psql -U dwh_user -d bank_dwh
```

```sql
-- STG
select batch_id, count(*) from stg.transactions_raw group by 1 order by 1;
select batch_id, count(*) from stg.clients_raw group by 1 order by 1;
-- ODS
select count(*), count(distinct txn_id) from ods.ods_transactions;
select status, count(*) from ods.ods_transactions group by 1;
select * from ods.clients_scd2 where client_id = 'C00015' order by dbt_valid_from;
select count(*) from ods.ods_clients_current;
-- META
select * from meta.load_log order by loaded_at desc limit 20;
select * from meta.dq_results where violations > 0 order by checked_at desc;
```

Остановить и удалить данные: `docker compose down -v`.

## Evidence

| Файл | Что подтверждает |
|---|---|
| [`evidence/00_dag_structure_and_runs.txt`](evidence/00_dag_structure_and_runs.txt) | структура DAG и статусы всех задач по запускам (4 запуска, плохой пакет failed) |
| [`evidence/logs/01_batch_2026-12-01.log`](evidence/logs) … `04_batch_2026-12-03.log` | логи успешных запусков: загрузка, DQ, dbt snapshot/run/test, размеры слоёв |
| [`evidence/logs/03_repeat_batch_2026-12-02.log`](evidence/logs/03_repeat_batch_2026-12-02.log) | повтор пакета без лишних записей |
| [`evidence/logs/05_bad_batch_2026-12-04.log`](evidence/logs/05_bad_batch_2026-12-04.log) | обнаружение нарушений, задача failed |
| [`evidence/06_checks.txt`](evidence/06_checks.txt) | результаты `sql/check_results.sql`: слои, инкремент, опоздавшие записи, дубли, SCD2, DQ, журнал |
| [`evidence/07_full_refresh_equivalence.txt`](evidence/07_full_refresh_equivalence.txt) | инкремент совпадает с полной пересборкой |

Как получены: прогон на Apache Airflow 2.11.0 (`airflow dags test bank_pipeline <date>`),
dbt-core 1.9.8 / dbt-postgres 1.9.1 (те же версии, что в образе), PostgreSQL 16. Docker на
машине, где снимались логи, не было, поэтому пайплайн запускался локально, вне контейнеров,
с тем же кодом и теми же переменными окружения.

## Структура репозитория

```text
dags/bank_pipeline.py        DAG
scripts/                     генератор, загрузка в STG, DQ, журнал, проверки результата
sql/init/001_schema.sql      схемы и таблицы STG/META
sql/check_results.sql        запросы для проверки результата
dbt/                         проект dbt: ODS-модели, SCD2-снапшот, тесты, макросы
sample_data/batches/         зафиксированные входные пакеты
evidence/                    логи и результаты проверок
docker-compose.yml, Dockerfile, requirements.txt, .env.example
```

## Использование ИИ

Использование ИИ

При выполнении ДЗ я использовал Claude как ассистента для разработки

Как использовался ИИ:

обсуждение и выбор архитектуры, способ инкрементальной загрузки, SCD2 для клиентов
написание кода: клод помогал со следующими вещами: генератор данных, DAG, скрипты загрузки и проверок, dbt-модели, снапшот и тесты, Docker-окружение
локальный прогон пайплайна и сбор логов в evidence/

Сам: разработал архитектуру (слои STG → ODS + META, инкремент delete+insert, SCD2 для клиентов, проверки качества), проверял промежуточные результаты и принимал решения о доработках. Проверил итог по evidence/: размеры слоёв после каждого пакета, повторный запуск без дублей, остановку пайплайна на плохом пакете, совпадение инкремента с полной пересборкой
