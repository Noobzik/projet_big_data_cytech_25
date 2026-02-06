import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px

# Configuration de la page
st.set_page_config(page_title="NYC Taxi Dashboard", layout="wide")
nb_samples = 1000

# 1. Connexion à la base de données
@st.cache_resource
def get_connection():
    return psycopg2.connect(
        host="localhost",
        database="warehouse",
        user="admin",
        password="password123"
    )

# 2. Chargement des données
@st.cache_data 
def load_data(limit):
    conn = get_connection()
    query = f"SELECT * FROM fact_trips LIMIT {limit}"
    return pd.read_sql_query(query, conn)

@st.cache_data
def load_data2(limit):
    conn = get_connection()
    query = f"""
        SELECT f.total_amount, f.vendor_id, z.borough_id, z.zone_name 
        FROM fact_trips f 
        JOIN zones z ON f.pickup_zone_id = z.id 
        LIMIT {limit}
    """
    return pd.read_sql_query(query, conn)

@st.cache_data
def load_full_data(limit):
    conn = get_connection()
    query = f"""
        SELECT 
            f.*, 
            z.zone_name, 
            b.name AS borough_name
        FROM fact_trips f 
        JOIN zones z ON f.pickup_zone_id = z.id 
        JOIN boroughs b ON z.borough_id = b.id
        LIMIT {limit}
    """
    return pd.read_sql_query(query, conn)

# --- INTERFACE ---
st.title("Dashboard NYC Taxi Ingestion")

try:

    df = load_full_data(nb_samples)
    vendor_names = {1: "Creative Mobile Technologies, LLC", 2: "Curb Mobility, LLC",
                    3: "Myle Technologies Inc", 7:"Helix"}
    df['vendor_name'] = df['vendor_id'].map(vendor_names)

    # Barre latérale pour les filtres
    st.sidebar.header("Filtres")

    # --- FILTRE TRIP_DISTANCE ---
    dist_min = st.sidebar.slider("Distance minimale (miles)", 0.0, 50.0, 0.0)

    # --- FILTRE TOTAL_AMOUNT ---
    amount_min = st.sidebar.slider("Prix minimal ($)", 0.0, 100.0, 0.0)

    # --- FILTRE VENDOR_NAME ---
    vendor_options = df['vendor_name'].unique().tolist()

    selected_vendors = st.sidebar.multiselect(
        "Choisir le(s) Vendor(s) :",
        options=vendor_options,
        default=vendor_options
    )

    # --- FILTRE BOROUGH_NAME ---
    borough_options = df['borough_name'].unique().tolist()

    selected_boroughs = st.sidebar.multiselect(
        "Choisir le(s) Pickup Borough(s) :",
        options=borough_options,
        default=borough_options
    )
    
    # Filtrage des données
    df_filtered = df[ (df['trip_distance'] >= dist_min) \
                        & (df['total_amount']>= amount_min) \
                            & (df['vendor_name'].isin(selected_vendors)) \
                                & (df['borough_name'].isin(selected_boroughs)) ]

    # Affichage des KPIs
    col1, col2, col3 = st.columns(3)
    col1.metric("Courses affichées", len(df_filtered))
    col2.metric("Prix moyen", f"{df_filtered['total_amount'].mean():.2f} $")
    col3.metric("Distance totale", f"{df_filtered['trip_distance'].sum():.0f} mi")

    # Graphique interactif 1
    st.subheader("Relation Distance vs Prix")
    fig1 = px.scatter(df_filtered, x="trip_distance", y="total_amount", 
                      color="borough_name", hover_data=['pickup_datetime'])
    st.plotly_chart(fig1, use_container_width=True)

    # --- Graphique interactif 2 : Prix moyen par Zone ---
    st.subheader("Prix Moyen par Pickup Borough")
    df2_grouped = df_filtered.groupby(['vendor_name', 'borough_name'], 
                                       as_index=False)['total_amount'].mean()
    
    # Correction : px.bar (pas bars)
    fig2 = px.bar(
        df2_grouped, 
        x='borough_name', 
        y='total_amount',
        color='vendor_name',
        barmode="group"
    )
    # Pour rendre l'axe X lisible si tu as beaucoup de zones
    fig2.update_layout(xaxis={'categoryorder':'total descending'})
    
    st.plotly_chart(fig2, use_container_width=True)

except Exception as e:
    st.error(f"Erreur de connexion : {e}")