-- Схемы и таблицы хранилища. Скрипт идемпотентен: его выполняет и init-каталог
-- Postgres в Docker, и задача ensure_schema в DAG перед каждой загрузкой.

create schema if not exists stg;
create schema if not exists ods;
create schema if not exists meta;

-- STG: исходные строки CSV «как есть» (все поля text) + технические поля.
-- Пакеты накапливаются; повтор пакета заменяет только его строки (batch_id).
create table if not exists stg.transactions_raw (
    txn_id      text,
    client_id   text,
    amount      text,
    currency    text,
    mcc         text,
    status      text,
    event_ts    text,
    updated_at  text,
    batch_id    date        not null,
    source_file text        not null,
    loaded_at   timestamptz not null default now()
);
create index if not exists ix_stg_txn_batch on stg.transactions_raw (batch_id);

create table if not exists stg.clients_raw (
    client_id   text,
    segment     text,
    city        text,
    tariff      text,
    status      text,
    updated_at  text,
    batch_id    date        not null,
    source_file text        not null,
    loaded_at   timestamptz not null default now()
);
create index if not exists ix_stg_clients_batch on stg.clients_raw (batch_id);

-- META: журнал загрузок (хранение прогресса) и результаты проверок качества.
create table if not exists meta.load_log (
    batch_id    date        not null,
    layer       text        not null,
    table_name  text        not null,
    row_count   bigint      not null,
    run_id      text,
    loaded_at   timestamptz not null default now()
);

create table if not exists meta.dq_results (
    batch_id    date        not null,
    check_name  text        not null,
    severity    text        not null,   -- critical | warning
    violations  bigint      not null,
    run_id      text,
    checked_at  timestamptz not null default now()
);
