import streamlit as st
import pandas as pd
import numpy as np
import psycopg2
import xgboost as xgb
import matplotlib.pyplot as plt
from sklearn.metrics import mean_squared_error

# =========================
# CONFIG STREAMLIT
# =========================
st.set_page_config(
    page_title="NYC Taxi – ML Dashboard",
    layout="wide"
)

st.title("🚕 NYC Taxi – Prédictions & Feature Importance")

# =========================
# PARAMÈTRES
# =========================
DB_CONFIG = {
    "host": "localhost",
    "database": "warehouse",
    "user": "admin",
    "password": "password123"
}

MODEL_PATH = "ex05_ml_prediction_service/taxi_model.json"

FEATURES = [
    'vendor_id', 'trip_distance', 'pickup_zone_id', 'dropoff_zone_id',
    'hour', 'day_of_week', 'day_of_week_id', 'borough_id', 'passenger_count'
]

# =========================
# CONNEXION DB
# =========================
@st.cache_resource
def get_connection():
    return psycopg2.connect(**DB_CONFIG)

# =========================
# CHARGEMENT DES DONNÉES
# =========================
@st.cache_data
def load_data(limit):
    conn = get_connection()
    query = f"""
        SELECT 
            f.*, 
            z.zone_name, 
            b.id AS borough_id,
            b.name AS borough_name
        FROM fact_trips f 
        JOIN zones z ON f.pickup_zone_id = z.id 
        JOIN boroughs b ON z.borough_id = b.id
        LIMIT {limit}
    """
    return pd.read_sql_query(query, conn)

# =========================
# PREPROCESSING (léger)
# =========================
def preprocess_data(df):
    df = df[(df['total_amount'] > 0) & (df['total_amount'] < 150)].copy()
    df = df[(df['trip_distance'] > 0) & (df['trip_distance'] < 40)].copy()

    df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])
    df['hour'] = df['pickup_datetime'].dt.hour
    df['day_of_week'] = df['pickup_datetime'].dt.dayofweek
    df['day_of_week_id'] = df['pickup_datetime'].dt.day

    categorical_cols = ['vendor_id', 'pickup_zone_id', 'dropoff_zone_id']
    for col in categorical_cols:
        df[col] = df[col].astype('category')

    return df

# =========================
# CHARGEMENT MODÈLE
# =========================
@st.cache_resource
def load_model():
    model = xgb.XGBRegressor()
    model.load_model(MODEL_PATH)
    return model

# =========================
# SIDEBAR
# =========================
st.sidebar.header("⚙️ Paramètres")

nb_samples = st.sidebar.slider(
    "Nombre de courses analysées",
    min_value=500,
    max_value=20000,
    value=5000,
    step=500
)

# =========================
# PIPELINE
# =========================
with st.spinner("Chargement des données depuis le warehouse..."):
    df_raw = load_data(nb_samples)
    df = preprocess_data(df_raw)
    model = load_model()

st.success(f"{len(df)} courses chargées depuis le warehouse")
#st.success(f"df.columns = {df.columns}")

# =========================
# PRÉDICTIONS
# =========================
X = df[FEATURES]
y_true = df['total_amount']
y_pred = model.predict(X)

df['prediction'] = y_pred

# =========================
# KPI
# =========================
rmse = np.sqrt(mean_squared_error(y_true, y_pred))

col1, col2, col3 = st.columns(3)
col1.metric("RMSE", f"{rmse:.2f} $")
col2.metric("Moyenne réelle", f"{y_true.mean():.2f} $")
col3.metric("Moyenne prédite", f"{y_pred.mean():.2f} $")

# =========================
# VISUALISATIONS
# =========================
tab1, tab2, tab3 = st.tabs([
    "Réel vs Prédit",
    "Distribution",
    "Feature Importance"
])

# ---- Réel vs Prédit
with tab1:
    fig, ax = plt.subplots()
    ax.scatter(y_true, y_pred, alpha=0.4)
    ax.plot([0, 150], [0, 150], linestyle="--")
    ax.set_xlabel("Montant réel ($)")
    ax.set_ylabel("Montant prédit ($)")
    ax.set_title("Total Amount – Réel vs Prédit")
    st.pyplot(fig)

# ---- Distribution
with tab2:
    fig, ax = plt.subplots()
    ax.hist(y_true, bins=50, alpha=0.6, label="Réel")
    ax.hist(y_pred, bins=50, alpha=0.6, label="Prédit")
    ax.legend()
    ax.set_xlabel("Montant ($)")
    ax.set_ylabel("Fréquence")
    st.pyplot(fig)

# ---- Feature Importance
with tab3:
    booster = model.get_booster()
    importance = booster.get_score(importance_type="gain")

    feature_map = {
        f"f{i}": feature
        for i, feature in enumerate(FEATURES)
    }

    importance_df = (
        pd.DataFrame(
            importance.items(),
            columns=["Feature", "Gain"]
        )
    )

    importance_df["Feature"] = importance_df["Feature"].map(feature_map)
    importance_df = importance_df.sort_values(by="Gain", ascending=False)

    fig, ax = plt.subplots()
    ax.barh(importance_df["Feature"], importance_df["Gain"])
    ax.invert_yaxis()
    ax.set_xlabel("Gain")
    ax.set_title("Importance des variables – XGBoost")

    st.pyplot(fig)
    st.dataframe(importance_df, use_container_width=True)


# =========================
# FOOTER
# =========================
st.markdown("---")
st.caption("Warehouse PostgreSQL • XGBoost • Streamlit")
