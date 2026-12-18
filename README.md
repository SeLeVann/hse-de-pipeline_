# ДЗ2–ДЗ3: пайплайн, витрина и дашборд синтетического цифрового банка

Репозиторий содержит два домашних задания курса «Введение в Data Engineering»:

* **[ДЗ3. Аналитическая витрина и дашборд](#дз3-аналитическая-витрина-и-дашборд)** — этот раздел;
* **[ДЗ2. Хранилище и оркестрация в Airflow](#дз2-хранилище-и-оркестрация-пайплайна-в-apache-airflow)** — ниже, без изменений по сути.

## ⚠️ Все данные выдуманные (синтетические)

**Все данные в репозитории — фейковые.** Они не взяты ни у какого банка, компании или человека.
Это не выгрузка, не обезличенная копия и не выборка из реальной системы. Клиенты, операции, суммы,
города, сегменты и тарифы сгенерированы случайно скриптом
[`scripts/generate_data.py`](scripts/generate_data.py). «Цифровой банк» — условная учебная
предметная область.

**Как сгенерированы:**
* **Источник случайности:** только стандартная библиотека Python (`random`, `csv`, `datetime`).
  Генератор детерминирован: `random.Random(2026)` (seed = 2026), повторный запуск даёт побайтно
  те же файлы.
* **Клиенты** (`clients.csv`):
  * в первый день 200 клиентов с идентификаторами `C00001…C00200`, в следующие дни по 5 новых;
  * сегмент выбирается случайно из `mass`/`premium`/`business`: у первых 200 клиентов с весами
    70/20/10, у новых равновероятно. Город — из фиксированного списка из 6 городов. Тариф — из
    `basic`/`plus`/`max`, у новых клиентов `basic`;
  * каждый день у 15 случайных клиентов меняется один атрибут (сегмент, город, тариф или статус
    `active`/`blocked`), так появляется SCD2-история.
* **Операции** (`transactions.csv`):
  * каждый день случайное число операций, от 550 до 650. Идентификаторы `T0000001…` идут подряд,
    клиент — случайный из активных;
  * сумма — `lognormvariate(5.5, 1.0)`, в среднем около 400. MCC-код — случайный из 10 типовых
    кодов, время — случайное в течение дня;
  * около 60% операций сразу `settled`, остальные `authorized`.
* **Намеренно заложенные «трудные» случаи**, чтобы было что обрабатывать в пайплайне:
  * в следующие 2 дня часть `authorized` получает новый статус: `settled` или `reversed`
    (около 15% отмен);
  * 10 опоздавших операций в день: событие было вчера, пришло только сегодня;
  * 5 точных дублей строк в каждом пакете;
  * отдельный «плохой» пакет `2026-12-04` с ошибками для проверок качества: отрицательная сумма,
    пустой клиент, сумма «abc», валюта USD, статус `pending`.

Команды:
* `python3 scripts/generate_data.py --days 14` — пакеты `2026-12-01..14`;
* `python3 scripts/generate_data.py --bad 2026-12-04` — плохой пакет;
* без параметров — 3 пакета ДЗ2.

Никаких персональных данных в репозитории нет.

---

# ДЗ3. Аналитическая витрина и дашборд

| Критерий ДЗ3 | Где реализовано и чем подтверждено |
|---|---|
| Проект аналитического результата | раздел [Проект витрины](#проект-витрины) |
| Работающая витрина | [`dbt/models/dm/`](dbt/models/dm), задачи `dbt_run_dm`/`dbt_test_dm` в DAG; [`evidence/hw3/00_mart_object.txt`](evidence/hw3/00_mart_object.txt) |
| Базовый дашборд | [`dashboard/app.py`](dashboard/app.py) (Streamlit); скриншоты в [`evidence/hw3/screenshots/`](evidence/hw3/screenshots) |
| Проверки и воспроизводимость | 13 dbt-тестов витрины, сверка BI с SQL, повтор пакета: [`evidence/hw3/`](evidence/hw3) |
| **Доп.: инкрементальное обновление витрины** | delete+insert только затронутых дней: [`evidence/hw3/02_incremental_mart.txt`](evidence/hw3/02_incremental_mart.txt) |

## Связь с ДЗ2

Витрина продолжает проект ДЗ2 и строится из его ODS: `ods.ods_transactions` (операция в последнем
состоянии) и `ods.clients_scd2` (SCD2-история клиентов). Extract/Load не переписывались: DAG
`bank_pipeline` из ДЗ2 получил две новые задачи после тестов ODS:

```
… dbt_run_ods ─ dbt_test ─ dbt_run_dm ─ dbt_test_dm ─ log_layer_counts
```

Для дашборда трёх дней ДЗ2 мало, поэтому генератор получил параметр `--days`:
`python3 scripts/generate_data.py --days 14` создаёт пакеты `2026-12-01..14`. Пакеты 01–03 при этом
совпадают с ДЗ2 побайтно, а «плохой» пакет `2026-12-04` из ДЗ2 остаётся на месте и по-прежнему
отклоняется проверками качества. Нормальные данные 4 декабря приходят вместе с пакетом
`2026-12-05`, как если бы источник переотправил их, и попадают в ODS как опоздавшие записи.
Смена статуса операций приходит в течение 2 дней после операции (окно клиринга).

## Проект витрины

**Потребитель:** руководитель направления карточных продуктов и продуктовый аналитик.

**Вопросы:**
1. Как меняются оборот и число операций по дням и по сегментам клиентов?
2. Какой сегмент даёт больше оборота на клиента и какой у него средний чек?
3. В каком сегменте выше доля отменённых операций?

**Логическая модель:** звезда из двух уровней одной витрины.

| Объект | Гранулярность и ключ | Измерения | Показатели |
|---|---|---|---|
| `dm.dm_segment_day` — основная витрина дашборда | одна строка на **(event_date, segment)** | день операции, сегмент клиента | `txn_cnt`, `settled_cnt`, `settled_amount_mxn`, `authorized_cnt`, `authorized_amount_mxn`, `reversed_cnt`, `reversed_amount_mxn`, `active_clients`, `avg_check_mxn`, `reversed_share` |
| `dm.dm_client_day` — детальный слой | одна строка на **(event_date, client_id)** | день, клиент, сегмент, город, тариф | те же количества и суммы по клиенту, `is_active` |

Детальный слой нужен, чтобы правильно считать **уникальных клиентов за период**: дневные
`active_clients` по дням складывать нельзя.

**Правила расчёта:**

| Показатель | Определение | Единицы |
|---|---|---|
| Оборот `settled_amount_mxn` | сумма операций в статусе `settled` | MXN |
| Операции `txn_cnt` | все операции дня во всех статусах | шт |
| Активный клиент | клиент хотя бы с одной неотменённой операцией (`status <> 'reversed'`) за день или период | чел. |
| Средний чек | оборот / число проведённых операций за период — **отношение сумм** | MXN |
| Доля отмен | `reversed_cnt / txn_cnt` за период — отношение сумм | доля или % |
| Оборот на клиента | оборот / уникальные активные клиенты за период | MXN |

**Фильтры включения:**
* только операции из ODS, то есть пакеты, прошедшие проверки качества;
* день — `event_ts::date`, день совершения операции, а не дата пакета;
* статус — последний известный (из ODS), поэтому показатели последних двух дней ещё меняются,
  пока операции из `authorized` переходят в `settled` или `reversed`.

**Сегмент — на конец дня операции (point-in-time по SCD2).** Если клиент перешёл из `mass` в
`premium` 2 декабря в 21:19, весь его день 2 декабря и дальше относится к `premium` (пример в
[`00_mart_object.txt`](evidence/hw3/00_mart_object.txt)). Так один клиент за день попадает ровно
в один сегмент, и дневные `active_clients` можно складывать по сегментам. Для опоздавшей операции
клиента, заведённого позже дня операции, берётся первая версия клиента.

**Физическое представление и обновление.** Обе витрины — **таблицы** PostgreSQL (dbt
`incremental`, `delete+insert` по `event_date`), а не view:
* дашборд читает готовые агрегаты, а не пересчитывает ODS и point-in-time join на каждый клик;
* таблицу можно обновлять по частям и проверять тестами как сохранённый результат.

Обычный запуск DAG пересчитывает только **дни, затронутые пакетом** (макрос
[`dm_affected_dates`](dbt/macros/dm_affected_dates.sql)):
* дни строк ODS, пришедших в этом пакете впервые (`first_batch_id`) или обновлённых им
  (`source_batch_id`, смена статуса);
* сам день пакета, потому что изменения клиентов в этот день меняют сегмент.

Затронутый день удаляется и пересчитывается целиком из текущего ODS, поэтому повтор пакета или
лишний пересчёт не меняют итог. `dbt run --full-refresh --select dm` пересобирает витрину целиком.

## Путь данных

```mermaid
flowchart LR
    CSV[batches/&lt;day&gt;/*.csv] --> STG[(STG)]
    STG -->|dq_stg| ODS[(ods.ods_transactions)]
    STG --> SCD[(ods.clients_scd2)]
    ODS --> CD[(dm.dm_client_day<br/>клиент × день)]
    SCD -->|сегмент на конец дня| CD
    CD --> SD[(dm.dm_segment_day<br/>день × сегмент)]
    SD --> BI[Дашборд Streamlit]
    CD -->|уникальные клиенты за период| BI
```

## Дашборд

[`dashboard/app.py`](dashboard/app.py), SQL карточек — в [`dashboard/queries.py`](dashboard/queries.py).
BI-инструмент — Streamlit + Plotly, подключение к PostgreSQL через те же переменные `POSTGRES_*`.
Конфигурация дашборда целиком в коде, поэтому переносится вместе с репозиторием.

| Карточка | Что показывает | Источник |
|---|---|---|
| 1. Ключевые показатели | оборот (MXN), операции (шт), уникальные активные клиенты (чел.), средний чек (MXN), доля отмен (%) | `dm_segment_day`; клиенты — `count(distinct)` по `dm_client_day` |
| 2. Динамика | оборот по дням, столбцы с разбивкой по сегментам, MXN | `dm_segment_day` |
| 3. Сравнение сегментов | таблица: оборот, операции, клиенты, средний чек, доля отмен, оборот на клиента | `dm_segment_day` + `dm_client_day` |

**Фильтры:** период (день операции) и сегмент клиента. Оба фильтра меняют **все три карточки**.
Сравните скриншоты:
* [без фильтра](evidence/hw3/screenshots/dashboard_all.png): все сегменты, 01–14.12;
* [с фильтром](evidence/hw3/screenshots/dashboard_filter_premium.png): `premium`, 05–14.12.

Начальные фильтры можно задать в URL: `?from=2026-12-05&to=2026-12-14&segment=premium`.

![Дашборд с фильтром premium](evidence/hw3/screenshots/dashboard_filter_premium.png)

## Проверки

**Автоматические проверки витрины** (`dbt test --select dm`, задача `dbt_test_dm`, 13 тестов):

| Проверка | Тип | Что ловит |
|---|---|---|
| `assert_dm_segment_day_key_unique`, `assert_dm_client_day_key_unique` | ключ | дубли (event_date, segment) и (event_date, client_id) |
| `not_null` на ключах и показателях, `accepted_values` сегмента | обязательные поля | пустые ключи, неизвестный сегмент, клиент без версии SCD2 |
| `assert_dm_reconciles_with_ods` | содержательная сверка | по каждому дню: операции, проведённые, оборот, отмены и уникальные активные клиенты в витрине = независимый расчёт по ODS |
| `assert_dm_segment_matches_client_day` | сверка агрегата с деталями | `dm_segment_day` = агрегат `dm_client_day` по (день, сегмент) |

**Сверка BI с SQL** ([`scripts/bi_reconcile.py`](scripts/bi_reconcile.py) →
[`05_bi_vs_sql.txt`](evidence/hw3/05_bi_vs_sql.txt)): для фильтров с обоих скриншотов KPI
дашборда (те же запросы, что рисует дашборд) сравниваются с независимым расчётом по ODS + SCD2.
Все 5 показателей совпали. Например, для `premium`, 05–14.12:
* оборот 383 328.66 MXN;
* 1 390 операций;
* 71 активный клиент;
* средний чек 392.35 MXN;
* доля отмен 1.80 %.

**Повтор на том же входе** ([`03_repeat_same_input.txt`](evidence/hw3/03_repeat_same_input.txt)):
после загрузки всех 14 дней пакет `2026-12-10` запущен повторно. Строки, суммы и md5 обеих таблиц
витрины до и после совпали: 42 и 2 765 строк, оборот 2 364 652.53 MXN.

## Инкрементальное обновление витрины (дополнительная часть)

Подтверждение — [`evidence/hw3/02_incremental_mart.txt`](evidence/hw3/02_incremental_mart.txt):
* **Затронутые дни обновляются, остальные нет.** Первый пакет строит витрину целиком (`SELECT`).
  Дальше каждый пакет пересчитывает 3 дня (9 строк `dm_segment_day`) из 14. Пакет 12-05 пересчитывает
  4 дня, потому что содержит и переотправленный 12-04. Время пересчёта дней показывает, что старые
  дни не перезаписывались.
* **Новые и изменённые детали меняют агрегат.** День 12-13 после пакета 12-13 по STG: 323
  проведённые операции, 124 430.98 MXN. После пакета 12-14, где пришли смены статусов, в витрине:
  364 операции, 140 862.20 MXN.
* **Повтор не искажает итог**, см. выше.
* **Инкремент = полный пересчёт.** После цепочки инкрементов и повтора `dbt run --full-refresh
  --select dm` дал тот же md5 обеих таблиц
  ([`04_full_refresh_and_tests.txt`](evidence/hw3/04_full_refresh_and_tests.txt)).

## Запуск ДЗ3

Нужны Docker и Docker Compose. Входные пакеты уже лежат в `sample_data/batches/`.
Перегенерировать их можно так: `python3 scripts/generate_data.py --days 14` и
`python3 scripts/generate_data.py --bad 2026-12-04`.

```bash
cp .env.example .env
docker compose up -d --build
```

Пакеты по порядку, каждый — один запуск DAG; `max_active_runs=1` ставит их в очередь:

```bash
for d in 01 02 03 04 05 06 07 08 09 10 11 12 13 14; do
  docker compose exec airflow-scheduler airflow dags trigger bank_pipeline -c "{\"batch_id\": \"2026-12-$d\"}"
done
```

Запуск `2026-12-04` должен завершиться `failed` на `dq_stg`, остальные — `success`. Ход видно в
Airflow: http://localhost:18080.

* **Дашборд:** http://localhost:18501 (сервис `dashboard`, порт `DASHBOARD_PORT`). Открывать после
  того, как DAG отработает хотя бы один пакет; до этого страница покажет «витрина ещё не построена».
* **Дашборд без Docker:** к любому PostgreSQL, где уже построена витрина:

  ```bash
  python3 -m venv .venv && .venv/bin/pip install -r dashboard/requirements.txt
  POSTGRES_HOST=localhost POSTGRES_PORT=15432 POSTGRES_USER=dwh_user POSTGRES_PASSWORD=change_me_local \
    POSTGRES_DB=bank_dwh .venv/bin/streamlit run dashboard/app.py
  ```

  Откроется http://localhost:8501. Значения `POSTGRES_*` — из вашего `.env`.
* **Подключение другого BI** (Metabase, Superset, DBeaver): PostgreSQL `localhost:15432`, база,
  пользователь и пароль — из `.env`, таблицы `dm.dm_segment_day` и `dm.dm_client_day`. SQL карточек
  — в `dashboard/queries.py`.

Проверки и evidence вручную:

```bash
docker compose exec airflow-scheduler /opt/dbt-venv/bin/dbt test --select dm --project-dir /app/dbt --profiles-dir /app/dbt
docker compose exec -e PYTHONPATH=/app/scripts airflow-scheduler /opt/dbt-venv/bin/python /app/scripts/bi_reconcile.py
docker compose exec airflow-scheduler /opt/dbt-venv/bin/python /app/scripts/dm_fingerprint.py
docker compose exec airflow-scheduler airflow dags trigger bank_pipeline -c '{"batch_id": "2026-12-10"}'   # повтор
docker compose exec airflow-scheduler /opt/dbt-venv/bin/python /app/scripts/dm_fingerprint.py      # тот же md5
```

Подробности запуска, переменные и структура — в разделе ДЗ2 ниже.

## Evidence ДЗ3

| Файл | Что подтверждает |
|---|---|
| [`00_mart_object.txt`](evidence/hw3/00_mart_object.txt) | объекты в схеме `dm`, структура, уникальность ключей, строки витрины, пример сегмента по SCD2 |
| [`01_dag_runs.txt`](evidence/hw3/01_dag_runs.txt) | задачи DAG и статусы 14 запусков (12-04 — `failed` на `dq_stg`) |
| [`02_incremental_mart.txt`](evidence/hw3/02_incremental_mart.txt) | инкремент: сколько дней и строк пересчитал каждый пакет, затронутые дни, изменение прошлого дня |
| [`03_repeat_same_input.txt`](evidence/hw3/03_repeat_same_input.txt) | повтор пакета 2026-12-10, витрина не изменилась |
| [`04_full_refresh_and_tests.txt`](evidence/hw3/04_full_refresh_and_tests.txt) | полная пересборка = инкремент; 13 тестов витрины PASS |
| [`05_bi_vs_sql.txt`](evidence/hw3/05_bi_vs_sql.txt) | KPI дашборда = SQL по ODS при тех же фильтрах |
| [`logs/`](evidence/hw3/logs) | логи всех 15 запусков DAG (`airflow dags test`) |
| [`screenshots/`](evidence/hw3/screenshots) | дашборд без фильтра и с фильтром |

Как получены: Apache Airflow 2.11.0 (`airflow dags test`), dbt-core 1.9.8 / dbt-postgres 1.9.1,
PostgreSQL 16, Streamlit 1.68. Как и в ДЗ2, Docker на машине не было, поэтому всё запускалось
локально, вне контейнеров, с тем же кодом. Сервис `dashboard` в docker-compose не проверялся в
контейнере.

## Использование ИИ (ДЗ3)

При выполнении ДЗ3 я использовал Claude (Anthropic, Claude Code) как ассистента.

---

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
