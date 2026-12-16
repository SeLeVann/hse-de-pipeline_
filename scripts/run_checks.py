"""Выполняет sql/check_results.sql и печатает результаты таблицами (для evidence).

    python scripts/run_checks.py > evidence/06_checks.txt
"""
import re
import sys

from common import PROJECT_ROOT, connect

SQL_FILE = PROJECT_ROOT / "sql" / "check_results.sql"


def render(cols, rows) -> str:
    cells = [[("" if v is None else str(v)) for v in r] for r in rows]
    widths = [max(len(c), *(len(r[i]) for r in cells)) if cells else len(c) for i, c in enumerate(cols)]
    line = lambda vals: " | ".join(v.ljust(w) for v, w in zip(vals, widths))
    return "\n".join([line(cols), "-+-".join("-" * w for w in widths), *(line(r) for r in cells)])


def main() -> None:
    text = SQL_FILE.read_text(encoding="utf-8")
    blocks = re.split(r"^-- name: ", text, flags=re.M)[1:]
    with connect() as conn, conn.cursor() as cur:
        for block in blocks:
            title, sql = block.split("\n", 1)
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            print(f"\n## {title.strip()}\n")
            print(render(cols, cur.fetchall()))
    sys.stdout.flush()


if __name__ == "__main__":
    main()
