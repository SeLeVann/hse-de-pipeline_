"""Создаёт схемы и таблицы STG/META, если их ещё нет (идемпотентно)."""
from common import SCHEMA_SQL, connect


def main() -> None:
    sql = SCHEMA_SQL.read_text(encoding="utf-8")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
    print(f"schema ok: {SCHEMA_SQL.name}")


if __name__ == "__main__":
    main()
