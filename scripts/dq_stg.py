"""Проверки качества пакета в STG до преобразования в ODS.

Критическое нарушение -> exit code 1 -> задача Airflow получает статус failed,
dbt для этого пакета не запускается. Результаты всех проверок пишутся в
meta.dq_results (и при успехе, и при ошибке).

Пример:
    python dq_stg.py 2026-12-02 --run-id manual
"""
import argparse
import sys

from common import connect

NUM = r"^-?[0-9]+(\.[0-9]+)?$"
TS = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}"

# (имя, важность, SQL, возвращающий число нарушений для пакета %(b)s)
CHECKS = [
    ("txn_id_not_null", "critical",
     "select count(*) from stg.transactions_raw where batch_id = %(b)s and coalesce(trim(txn_id), '') = ''"),
    ("txn_client_id_not_null", "critical",
     "select count(*) from stg.transactions_raw where batch_id = %(b)s and coalesce(trim(client_id), '') = ''"),
    ("txn_amount_numeric", "critical",
     f"select count(*) from stg.transactions_raw where batch_id = %(b)s and coalesce(amount, '') !~ '{NUM}'"),
    ("txn_amount_positive", "critical",
     f"select count(*) from stg.transactions_raw where batch_id = %(b)s and amount ~ '{NUM}' and amount::numeric <= 0"),
    ("txn_status_allowed", "critical",
     "select count(*) from stg.transactions_raw where batch_id = %(b)s "
     "and lower(coalesce(status, '')) not in ('authorized', 'settled', 'reversed')"),
    ("txn_currency_mxn", "critical",
     "select count(*) from stg.transactions_raw where batch_id = %(b)s and upper(coalesce(currency, '')) <> 'MXN'"),
    ("txn_timestamps_parseable", "critical",
     f"select count(*) from stg.transactions_raw where batch_id = %(b)s "
     f"and (coalesce(event_ts, '') !~ '{TS}' or coalesce(updated_at, '') !~ '{TS}')"),
    ("txn_client_known", "critical",
     # клиент должен быть известен из этого или прошлых пакетов clients
     "select count(*) from stg.transactions_raw t where t.batch_id = %(b)s and not exists "
     "(select 1 from stg.clients_raw c where c.client_id = t.client_id and c.batch_id <= %(b)s)"),
    ("clients_id_not_null", "critical",
     "select count(*) from stg.clients_raw where batch_id = %(b)s and coalesce(trim(client_id), '') = ''"),
    ("clients_segment_allowed", "critical",
     "select count(*) from stg.clients_raw where batch_id = %(b)s "
     "and lower(coalesce(segment, '')) not in ('mass', 'premium', 'business')"),
    # предупреждение: точные дубли строк в файле допустимы, ODS их схлопнет
    ("txn_exact_duplicates", "warning",
     "select coalesce(sum(cnt - 1), 0) from (select count(*) cnt from stg.transactions_raw "
     "where batch_id = %(b)s group by txn_id, status, updated_at having count(*) > 1) d"),
]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    parser.add_argument("--run-id", default="manual")
    args = parser.parse_args()

    failed = []
    with connect() as conn, conn.cursor() as cur:
        cur.execute("select count(*) from stg.transactions_raw where batch_id = %s", (args.batch_id,))
        if cur.fetchone()[0] == 0:
            print(f"ERROR: в STG нет транзакций пакета {args.batch_id}", file=sys.stderr)
            return 1
        for name, severity, sql in CHECKS:
            cur.execute(sql, {"b": args.batch_id})
            violations = int(cur.fetchone()[0])
            cur.execute(
                "insert into meta.dq_results (batch_id, check_name, severity, violations, run_id) "
                "values (%s, %s, %s, %s, %s)",
                (args.batch_id, name, severity, violations, args.run_id),
            )
            mark = "OK  " if violations == 0 else ("FAIL" if severity == "critical" else "WARN")
            print(f"[{mark}] {name:<26} {severity:<8} violations={violations}")
            if violations and severity == "critical":
                failed.append(name)

    if failed:
        print(f"ERROR: критические нарушения в пакете {args.batch_id}: {', '.join(failed)}", file=sys.stderr)
        return 1
    print(f"DQ пакета {args.batch_id}: все критические проверки пройдены")
    return 0


if __name__ == "__main__":
    sys.exit(main())
