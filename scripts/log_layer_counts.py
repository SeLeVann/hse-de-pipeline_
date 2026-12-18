"""Фиксирует размеры слоёв после обработки пакета и печатает сводку для evidence."""
import argparse

from common import connect

QUERIES = [
    ("stg", "stg.transactions_raw", "select count(*) from stg.transactions_raw"),
    ("stg", "stg.clients_raw", "select count(*) from stg.clients_raw"),
    ("ods", "ods.ods_transactions", "select count(*) from ods.ods_transactions"),
    ("ods", "ods.ods_transactions.distinct_txn_id", "select count(distinct txn_id) from ods.ods_transactions"),
    ("ods", "ods.clients_scd2", "select count(*) from ods.clients_scd2"),
    ("ods", "ods.ods_clients_current", "select count(*) from ods.ods_clients_current"),
    ("dm", "dm.dm_client_day", "select count(*) from dm.dm_client_day"),
    ("dm", "dm.dm_segment_day", "select count(*) from dm.dm_segment_day"),
    ("dm", "dm.dm_segment_day.settled_amount_mxn", "select coalesce(round(sum(settled_amount_mxn)), 0) from dm.dm_segment_day"),
]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("batch_id")
    p.add_argument("--run-id", default="manual")
    a = p.parse_args()
    with connect() as conn, conn.cursor() as cur:
        for layer, name, sql in QUERIES:
            cur.execute(sql)
            n = cur.fetchone()[0]
            cur.execute(
                "insert into meta.load_log (batch_id, layer, table_name, row_count, run_id) values (%s, %s, %s, %s, %s)",
                (a.batch_id, layer, name, n, a.run_id),
            )
            print(f"{name:<40} {n:>7}")
        cur.execute("select status, count(*) from ods.ods_transactions group by 1 order by 1")
        print("ods_transactions по статусам:", dict(cur.fetchall()))


if __name__ == "__main__":
    main()
