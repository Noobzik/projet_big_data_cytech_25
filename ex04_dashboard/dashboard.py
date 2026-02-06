import os
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine

st.set_page_config(page_title="NYC Taxi Dashboard", layout="wide")

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "spark")
DB_USER = os.getenv("DB_USER", "spark")
DB_PASS = os.getenv("DB_PASS", "spark")

engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

@st.cache_data
def load_df(query: str) -> pd.DataFrame:
    return pd.read_sql(query, engine)

st.title("NYC Taxi - Datamart Dashboard")

kpi = load_df("SELECT COUNT(*) AS nb_trips, AVG(total_amount) AS avg_total FROM fact_trip;")
c1, c2 = st.columns(2)
c1.metric("Nombre de trajets", int(kpi.loc[0, "nb_trips"]))
c2.metric("Prix moyen (total_amount)", round(float(kpi.loc[0, "avg_total"]), 2))

q_day = """
SELECT d.full_date,
       COUNT(*) AS nb_trips,
       AVG(f.total_amount) AS avg_total,
       SUM(f.total_amount) AS sum_total
FROM fact_trip f
JOIN dim_date d ON d.date_id = f.pickup_date_id
GROUP BY d.full_date
ORDER BY d.full_date;
"""
df_day = load_df(q_day)

colA, colB = st.columns(2)
with colA:
    st.subheader("Trajets par jour")
    st.line_chart(df_day.set_index("full_date")["nb_trips"])
with colB:
    st.subheader("CA total par jour")
    st.line_chart(df_day.set_index("full_date")["sum_total"])


q_hour = """
SELECT t.hour,
       COUNT(*) AS nb_trips,
       AVG(f.total_amount) AS avg_total
FROM fact_trip f
JOIN dim_time t ON t.time_id = f.pickup_time_id
GROUP BY t.hour
ORDER BY t.hour;
"""

df_hour = load_df(q_hour)
st.subheader("Trajets par heure")
st.bar_chart(df_hour.set_index("hour")["nb_trips"])

q_dist = "SELECT total_amount FROM fact_trip WHERE total_amount IS NOT NULL;"
df_dist = load_df(q_dist)

st.subheader("Distribution des prix (total_amount)")

bins = pd.cut(df_dist["total_amount"], bins=30)
hist = bins.value_counts().sort_index()

hist_df = hist.reset_index()
hist_df.columns = ["bin", "count"]
hist_df["bin"] = hist_df["bin"].astype(str)

st.bar_chart(hist_df.set_index("bin"))
