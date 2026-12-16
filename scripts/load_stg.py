"""Extract + Load: один CSV пакета -> STG.

Идемпотентность: в одной транзакции удаляем строки этого batch_id и вставляем
файл заново. Повтор пакета не создаёт дублей, другие пакеты не трогаются.

Пример:
    python load_stg.py transactions 2026-12-02 --run-id manual
"""
import argparse
import csv
import io
import sys

from common import DATA_DIR, connect

ENTITIES = {
    "transactions": (
        "stg.transactions_raw",
        ["txn_id", "client_id", "amount", "currency", "mcc", "status", "event_ts", "updated_at"],
    ),
    "clients": (
        "stg.clients_raw",
        ["client_id", "segment", "city", "tariff", "status", "updated_at"],
    ),
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("entity", choices=ENTITIES)
    parser.add_argument("batch_id", help="дата пакета YYYY-MM-DD")
    parser.add_argument("--run-id", default="manual")
    args = parser.parse_args()

    table, columns = ENTITIES[args.entity]
    path = DATA_DIR / args.batch_id / f"{args.entity}.csv"
    if not path.exists():
        print(f"ERROR: файл пакета не найден: {path}", file=sys.stderr)
        return 1

    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = set(columns) - set(reader.fieldnames or [])
        if missing:
            print(f"ERROR: в {path.name} нет колонок {sorted(missing)}", file=sys.stderr)
            return 1
        buf = io.StringIO()
        writer = csv.writer(buf)
        n = 0
        for row in reader:
            # Пустая строка CSV -> NULL (см. NULL '' в COPY ниже).
            writer.writerow([row[c] for c in columns] + [args.batch_id, f"{args.batch_id}/{path.name}"])
            n += 1
    buf.seek(0)

    cols = ", ".join(columns + ["batch_id", "source_file"])
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"delete from {table} where batch_id = %s", (args.batch_id,))
        deleted = cur.rowcount
        cur.copy_expert(f"copy {table} ({cols}) from stdin with (format csv, null '')", buf)
        cur.execute(
            "insert into meta.load_log (batch_id, layer, table_name, row_count, run_id) values (%s, 'stg', %s, %s, %s)",
            (args.batch_id, table, n, args.run_id),
        )
    print(f"{table}: batch {args.batch_id}: удалено прежних строк {deleted}, загружено {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
