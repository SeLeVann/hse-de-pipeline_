"""Отпечаток витрины: строки, суммы и md5 по всем полям, кроме dm_loaded_at.

Используется в evidence, чтобы показать, что повтор пакета и полная пересборка
дают ту же витрину, что и цепочка инкрементальных запусков.
    python scripts/dm_fingerprint.py
"""
from common import connect

QUERIES = {
    "dm.dm_segment_day": """
        select count(*), sum(txn_cnt), round(sum(settled_amount_mxn), 2), sum(active_clients),
               md5(string_agg(concat_ws('|', event_date, segment, txn_cnt, settled_cnt, settled_amount_mxn,
                   authorized_cnt, authorized_amount_mxn, reversed_cnt, reversed_amount_mxn, active_clients,
                   avg_check_mxn, reversed_share), ',' order by event_date, segment))
        from dm.dm_segment_day""",
    "dm.dm_client_day": """
        select count(*), sum(txn_cnt), round(sum(settled_amount_mxn), 2), count(*) filter (where is_active),
               md5(string_agg(concat_ws('|', event_date, client_id, segment, city, tariff, txn_cnt, settled_cnt,
                   settled_amount_mxn, authorized_cnt, authorized_amount_mxn, reversed_cnt, reversed_amount_mxn,
                   is_active), ',' order by event_date, client_id))
        from dm.dm_client_day""",
}


def main() -> None:
    print(f"{'object':<18} {'rows':>5} {'txn_cnt':>8} {'settled_mxn':>12} {'active':>7}  md5")
    with connect() as conn, conn.cursor() as cur:
        for name, sql in QUERIES.items():
            cur.execute(sql)
            rows, txn, amount, active, md5 = cur.fetchone()
            print(f"{name:<18} {rows:>5} {txn:>8} {amount:>12} {active:>7}  {md5}")


if __name__ == "__main__":
    main()
