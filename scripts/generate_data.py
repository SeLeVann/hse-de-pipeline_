"""Детерминированный генератор пакетов синтетического цифрового банка.

Данные полностью синтетические (без персональных данных). Каждый пакет — папка
sample_data/batches/<YYYY-MM-DD>/ с двумя файлами:

* clients.csv      — изменения справочника клиентов: в первом пакете все клиенты,
                     дальше только новые и изменившиеся (сегмент/город/тариф/статус);
* transactions.csv — события по карточным операциям: новые операции дня,
                     смена статуса прошлых операций (authorized -> settled/reversed),
                     опоздавшие операции прошлых дней и несколько точных дублей строк.

Запуск:
    python generate_data.py                 # три нормальных пакета 2026-12-01..03
    python generate_data.py --bad 2026-12-04  # пакет с намеренными нарушениями
"""
import argparse
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "sample_data" / "batches"
SEED = 2026
START = date(2026, 12, 1)
N_BATCHES = 3
CITIES = ["CDMX", "Guadalajara", "Monterrey", "Puebla", "Mérida", "Querétaro"]
SEGMENTS = ["mass", "premium", "business"]
TARIFFS = ["basic", "plus", "max"]
MCC = [5411, 5812, 5814, 4121, 5541, 5732, 5999, 4900, 5691, 7832]

CLIENT_COLS = ["client_id", "segment", "city", "tariff", "status", "updated_at"]
TXN_COLS = ["txn_id", "client_id", "amount", "currency", "mcc", "status", "event_ts", "updated_at"]


def ts(d: date, rnd: random.Random, hour_from: int = 0) -> str:
    t = datetime(d.year, d.month, d.day, rnd.randint(hour_from, 23), rnd.randint(0, 59), rnd.randint(0, 59))
    return t.strftime("%Y-%m-%d %H:%M:%S")


def write(path: Path, cols, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


def generate() -> None:
    rnd = random.Random(SEED)
    clients = {}      # client_id -> текущая версия
    open_txns = []    # операции в статусе authorized, которые могут обновиться
    txn_seq = 0

    for b in range(N_BATCHES):
        day = START + timedelta(days=b)
        client_rows, txn_rows = [], []

        # --- клиенты
        if b == 0:
            for i in range(1, 201):
                c = {"client_id": f"C{i:05d}", "segment": rnd.choices(SEGMENTS, [70, 20, 10])[0],
                     "city": rnd.choice(CITIES), "tariff": rnd.choice(TARIFFS), "status": "active",
                     "updated_at": ts(day, rnd, 0)[:10] + " 00:00:00"}
                clients[c["client_id"]] = c
                client_rows.append(dict(c))
        else:
            for cid in rnd.sample(sorted(clients), 15):           # изменения атрибутов
                c = dict(clients[cid])
                field = rnd.choice(["segment", "city", "tariff", "status"])
                pool = {"segment": SEGMENTS, "city": CITIES, "tariff": TARIFFS, "status": ["active", "blocked"]}[field]
                c[field] = rnd.choice([v for v in pool if v != c[field]])
                c["updated_at"] = ts(day, rnd, 6)
                clients[cid] = c
                client_rows.append(dict(c))
            for i in range(len(clients) + 1, len(clients) + 6):    # новые клиенты
                c = {"client_id": f"C{i:05d}", "segment": rnd.choice(SEGMENTS), "city": rnd.choice(CITIES),
                     "tariff": "basic", "status": "active", "updated_at": ts(day, rnd, 6)}
                clients[c["client_id"]] = c
                client_rows.append(dict(c))

        active = [cid for cid, c in clients.items() if c["status"] == "active"]
        prev_open = list(open_txns)  # обновлять будем только операции прошлых пакетов

        # --- новые операции дня
        for _ in range(rnd.randint(550, 650)):
            txn_seq += 1
            event = ts(day, rnd)
            t = {"txn_id": f"T{txn_seq:07d}", "client_id": rnd.choice(active),
                 "amount": f"{rnd.lognormvariate(5.5, 1.0):.2f}", "currency": "MXN",
                 "mcc": str(rnd.choice(MCC)), "status": "authorized", "event_ts": event, "updated_at": event}
            if rnd.random() < 0.6:                                  # часть сразу проведена
                t["status"] = "settled"
            else:
                open_txns.append(t)
            txn_rows.append(t)

        # --- смена статуса операций прошлых пакетов
        if b > 0:
            for t in rnd.sample(prev_open, min(80, len(prev_open))):
                upd = dict(t)
                upd["status"] = "reversed" if rnd.random() < 0.15 else "settled"
                upd["updated_at"] = ts(day, rnd, 1)
                txn_rows.append(upd)
                open_txns.remove(t)

            # --- опоздавшие операции: событие вчера, пришли только сегодня
            for _ in range(10):
                txn_seq += 1
                event = ts(day - timedelta(days=1), rnd, 20)
                txn_rows.append({"txn_id": f"T{txn_seq:07d}", "client_id": rnd.choice(active),
                                 "amount": f"{rnd.lognormvariate(5.5, 1.0):.2f}", "currency": "MXN",
                                 "mcc": str(rnd.choice(MCC)), "status": "settled",
                                 "event_ts": event, "updated_at": ts(day, rnd, 0)})

        # --- несколько точных дублей строк (источник иногда шлёт повторно)
        txn_rows += [dict(r) for r in rnd.sample(txn_rows, 5)]
        rnd.shuffle(txn_rows)

        write(ROOT / day.isoformat() / "clients.csv", CLIENT_COLS, client_rows)
        write(ROOT / day.isoformat() / "transactions.csv", TXN_COLS, txn_rows)
        print(f"{day}: clients={len(client_rows)} transactions={len(txn_rows)}")


def generate_bad(day: str) -> None:
    """Пакет с намеренными нарушениями для демонстрации падения DQ."""
    rows = [
        {"txn_id": "T9000001", "client_id": "C00001", "amount": "-150.00", "currency": "MXN", "mcc": "5411",
         "status": "settled", "event_ts": f"{day} 10:00:00", "updated_at": f"{day} 10:00:00"},
        {"txn_id": "T9000002", "client_id": "", "amount": "99.90", "currency": "MXN", "mcc": "5812",
         "status": "settled", "event_ts": f"{day} 11:00:00", "updated_at": f"{day} 11:00:00"},
        {"txn_id": "T9000003", "client_id": "C00002", "amount": "abc", "currency": "USD", "mcc": "5999",
         "status": "pending", "event_ts": f"{day} 12:00:00", "updated_at": f"{day} 12:00:00"},
        {"txn_id": "T9000004", "client_id": "C00003", "amount": "250.00", "currency": "MXN", "mcc": "5541",
         "status": "authorized", "event_ts": f"{day} 13:00:00", "updated_at": f"{day} 13:00:00"},
    ]
    write(ROOT / day / "clients.csv", CLIENT_COLS, [])
    write(ROOT / day / "transactions.csv", TXN_COLS, rows)
    print(f"{day}: плохой пакет, transactions={len(rows)}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--bad", metavar="YYYY-MM-DD", help="создать только пакет с нарушениями")
    a = p.parse_args()
    generate_bad(a.bad) if a.bad else generate()
