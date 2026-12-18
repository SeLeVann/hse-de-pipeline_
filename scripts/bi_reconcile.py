"""Сверка показателей дашборда с SQL при одинаковых фильтрах.

1. BI-запросы (dashboard/queries.py — ровно то, что рисует дашборд) по витрине.
2. Независимый расчёт тех же KPI прямо по ODS + SCD2, без витрины.
Обе части выполняются для фильтров со скриншотов evidence/hw3/screenshots.

    python scripts/bi_reconcile.py
"""
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dashboard"))
import queries as q  # noqa: E402
from common import connect  # noqa: E402

CASES = [
    ("все сегменты, 2026-12-01..14 (dashboard_all.png)",
     {"d1": date(2026, 12, 1), "d2": date(2026, 12, 14), "segments": ["mass", "premium", "business"]}),
    ("сегмент premium, 2026-12-05..14 (dashboard_filter_premium.png)",
     {"d1": date(2026, 12, 5), "d2": date(2026, 12, 14), "segments": ["premium"]}),
]

# Независимый расчёт по ODS: сегмент клиента на конец дня операции из SCD2
# (то же бизнес-правило, другой путь вычисления — без dm_client_day/dm_segment_day).
ODS_KPI = """
with t as (
    select o.*, (
        select s.segment from ods.clients_scd2 s
        where s.client_id = o.client_id
        order by (s.dbt_valid_from < o.event_date + 1) desc,
                 case when s.dbt_valid_from < o.event_date + 1 then s.dbt_valid_from end desc,
                 s.dbt_valid_from
        limit 1) as segment
    from ods.ods_transactions o
    where o.event_date between %(d1)s and %(d2)s
)
select coalesce(sum(amount_mxn) filter (where status = 'settled'), 0)                         as turnover_mxn,
       count(*)                                                                              as txn_cnt,
       round(avg(amount_mxn) filter (where status = 'settled'), 2)                           as avg_check_mxn,
       round(100.0 * count(*) filter (where status = 'reversed') / nullif(count(*), 0), 2)   as reversed_pct,
       count(distinct client_id) filter (where status <> 'reversed')                         as active_clients
from t
where segment = any(%(segments)s)
"""

FIELDS = ["turnover_mxn", "txn_cnt", "active_clients", "avg_check_mxn", "reversed_pct"]


def main() -> None:
    ok = True
    with connect() as conn, conn.cursor() as cur:
        for title, params in CASES:
            cur.execute(q.KPI, params)
            bi = dict(zip([d[0] for d in cur.description], cur.fetchone()))
            cur.execute(q.ACTIVE_CLIENTS, params)
            bi["active_clients"] = cur.fetchone()[0]
            cur.execute(ODS_KPI, params)
            ods = dict(zip([d[0] for d in cur.description], cur.fetchone()))
            print(f"\n## {title}\n")
            print(f"{'показатель':<16} {'дашборд (витрина)':>18} {'SQL по ODS':>14}  совпадает")
            for f in FIELDS:
                same = bi[f] == ods[f]
                ok &= same
                print(f"{f:<16} {str(bi[f]):>18} {str(ods[f]):>14}  {'да' if same else 'НЕТ'}")
    print("\nИТОГ:", "все показатели совпадают" if ok else "ЕСТЬ РАСХОЖДЕНИЯ")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
