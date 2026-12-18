"""Дашборд по витрине dm (ДЗ3). Запуск: streamlit run dashboard/app.py

Подключение к Postgres — из переменных окружения POSTGRES_* (как у пайплайна).
"""
import os
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import queries as q  # noqa: E402

SEGMENTS = ["mass", "premium", "business"]
SEGMENT_RU = {"mass": "Массовый", "premium": "Премиум", "business": "Бизнес"}
COLORS = {"mass": "#4C78A8", "premium": "#F58518", "business": "#54A24B"}

st.set_page_config(page_title="Карточные операции · витрина DM", layout="wide")


def connect():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ.get("POSTGRES_PASSWORD", ""),
        dbname=os.environ["POSTGRES_DB"],
    )


@st.cache_data(ttl=60)
def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params or {})
        return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def money(x) -> str:
    return "—" if x is None or pd.isna(x) else f"{float(x):,.0f}".replace(",", " ")


st.title("Карточные операции клиентов по сегментам")
st.caption(
    "Источник: витрина `dm.dm_segment_day` (день × сегмент) и её детальный слой "
    "`dm.dm_client_day` (клиент × день). Сегмент — на конец дня операции (SCD2). "
    "Статус операции — последний известный."
)

# ---------------------------------------------------------------- фильтры
try:
    lo, hi = query(q.BOUNDS).iloc[0]
except psycopg2.Error:
    lo = hi = None
if lo is None:
    st.warning("Витрина dm ещё не построена или пуста. Запустите DAG bank_pipeline по пакетам "
               "2026-12-01..14 (см. README → «Запуск ДЗ3») и обновите страницу.")
    st.stop()
# Начальные значения фильтров можно задать в URL (для воспроизводимых скриншотов):
#   ?from=2026-12-05&to=2026-12-14&segment=premium&segment=business
qp = st.query_params
d_from = pd.to_datetime(qp.get("from", lo)).date()
d_to = pd.to_datetime(qp.get("to", hi)).date()
seg_default = [s for s in qp.get_all("segment") if s in SEGMENTS] or SEGMENTS
f1, f2 = st.columns([2, 3])
with f1:
    period = st.date_input("Период (день операции)", value=(max(d_from, lo), min(d_to, hi)),
                           min_value=lo, max_value=hi)
with f2:
    segments = st.multiselect("Сегмент клиента", SEGMENTS, default=seg_default,
                              format_func=lambda s: SEGMENT_RU[s])
if not isinstance(period, (tuple, list)) or len(period) != 2 or not segments:
    st.info("Выберите начало и конец периода и хотя бы один сегмент.")
    st.stop()
params = {"d1": period[0], "d2": period[1], "segments": list(segments)}
st.caption(f"Фильтры применяются ко всем трём карточкам: {period[0]} — {period[1]}, "
           f"сегменты: {', '.join(SEGMENT_RU[s] for s in segments)}.")

# ---------------------------------------------------------------- карточка 1: KPI
st.subheader("1. Ключевые показатели за период")
kpi = query(q.KPI, params).iloc[0]
active = int(query(q.ACTIVE_CLIENTS, params).iloc[0]["active_clients"])
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Оборот, MXN", money(kpi.turnover_mxn), help="Сумма проведённых операций (status = settled).")
c2.metric("Операций, шт", money(kpi.txn_cnt), help="Все операции во всех статусах.")
c3.metric("Активных клиентов, чел.", money(active),
          help="Уникальные клиенты хотя бы с одной неотменённой операцией за период "
               "(count distinct по dm_client_day).")
c4.metric("Средний чек, MXN", money(kpi.avg_check_mxn),
          help="Оборот / число проведённых операций за период (отношение сумм).")
c5.metric("Доля отмен, %", "—" if pd.isna(kpi.reversed_pct) else f"{float(kpi.reversed_pct):.2f}",
          help="Отменённые (reversed) / все операции за период, %.")

# ---------------------------------------------------------------- карточка 2: динамика
st.subheader("2. Динамика оборота по дням, MXN")
trend = query(q.TREND, params)
if not trend.empty:
    trend["Сегмент"] = trend["segment"].map(SEGMENT_RU)
    trend["settled_amount_mxn"] = trend["settled_amount_mxn"].astype(float)
    fig = px.bar(trend, x="event_date", y="settled_amount_mxn", color="Сегмент",
                 color_discrete_map={SEGMENT_RU[k]: v for k, v in COLORS.items()},
                 labels={"event_date": "День операции", "settled_amount_mxn": "Оборот, MXN"},
                 hover_data={"txn_cnt": True, "active_clients": True})
    fig.update_layout(height=360, margin=dict(l=10, r=10, t=10, b=10), legend_title_text="Сегмент",
                      bargap=0.2, xaxis=dict(dtick="D1", tickformat="%d.%m"))
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Оборот — сумма settled-операций за день. Столбец дня = сумма сегментов. "
               "Последние 2 дня ещё могут вырасти: часть операций в статусе authorized.")

# ---------------------------------------------------------------- карточка 3: сравнение сегментов
st.subheader("3. Сравнение сегментов за период")
seg = query(q.BY_SEGMENT, params)
if not seg.empty:
    table = pd.DataFrame({
        "Сегмент": seg["segment"].map(SEGMENT_RU),
        "Оборот, MXN": seg["turnover_mxn"].astype(float).round(0),
        "Операций, шт": seg["txn_cnt"].astype(int),
        "Активных клиентов, чел.": seg["active_clients"].astype(int),
        "Средний чек, MXN": seg["avg_check_mxn"].astype(float),
        "Доля отмен, %": seg["reversed_pct"].astype(float),
        "Оборот на клиента, MXN": seg["turnover_per_client_mxn"].astype(float),
    })
    st.dataframe(table, hide_index=True, use_container_width=True,
                 column_config={c: st.column_config.NumberColumn(format="%.2f")
                                for c in ["Средний чек, MXN", "Доля отмен, %", "Оборот на клиента, MXN"]}
                 | {"Оборот, MXN": st.column_config.NumberColumn(format="%.0f")})
    st.caption("Средний чек, доля отмен и оборот на клиента пересчитаны из сумм за период; "
               "активные клиенты — уникальные за период внутри сегмента.")

with st.expander("SQL карточек (те же запросы использует scripts/bi_reconcile.py)"):
    for name in ["KPI", "ACTIVE_CLIENTS", "TREND", "BY_SEGMENT"]:
        st.markdown(f"**{name}**")
        st.code(getattr(q, name).strip(), language="sql")
