import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_squared_error
import xgboost as xgb


def load_data_from_minio(endpoint_url, bucket_name, file_path):
    """Charge les données depuis un bucket MinIO au format Parquet.

    Parameters
    ----------
    endpoint_url : str
        URL du endpoint MinIO (ex: ``"http://localhost:9000"``).
    bucket_name : str
        Nom du bucket MinIO contenant les données.
    file_path : str
        Chemin du fichier Parquet dans le bucket.
    Returns
    -------
    pandas.DataFrame
        DataFrame contenant les données chargées depuis MinIO.

    Raises
    ------
    FileNotFoundError
        Si le fichier Parquet est introuvable dans le bucket.
    """
    storage_options = {
        "key": "minio",
        "secret": "minio123",
        "client_kwargs": {"endpoint_url": endpoint_url}
    }
    url = f"s3://{bucket_name}/{file_path}"
    return pd.read_parquet(url, storage_options=storage_options)


def validate_data(df):
    """Vérifie l'intégrité minimale du dataset d'entrée.

    Effectue des contrôles de cohérence sur les colonnes essentielles
    avant le prétraitement et l'entraînement du modèle.

    Parameters
    ----------
    df : pandas.DataFrame
        Dataset brut contenant les données de courses de taxi.

    Returns
    -------
    bool
        ``True`` si toutes les validations sont satisfaites.

    Raises
    ------
    ValueError
        Si une colonne requise est manquante ou contient des valeurs invalides.
    """
    required_cols = ['trip_distance', 'total_amount', 'tpep_pickup_datetime']
    for col in required_cols:
        if col not in df.columns:
            raise ValueError(f"La colonne {col} est manquante.")

    if df['trip_distance'].isnull().any():
        raise ValueError(
            "La colonne trip_distance contient des valeurs nulles."
        )

    return True


def preprocess_data(df, mapping_path=None):
    """Nettoie et enrichit le dataset via du feature engineering.

    Les étapes incluent :
    - suppression des valeurs aberrantes
    - ajout de variables temporelles
    - encodage de variables catégorielles
    - enrichissement optionnel via un mapping géographique

    Parameters
    ----------
    df : pandas.DataFrame
        Dataset validé contenant les données de courses de taxi.

    mapping_path : str or None, optional
        Chemin vers un fichier CSV contenant la correspondance
        ``LocationID -> Borough`` (par défaut ``None``).

    Returns
    -------
    pandas.DataFrame
        Dataset prétraité et prêt pour l'entraînement du modèle.
    """
    # Nettoyage des valeurs aberrantes
    df = df[(df['total_amount'] > 0) & (df['total_amount'] < 150)].copy()
    df = df[(df['trip_distance'] > 0) & (df['trip_distance'] < 40)].copy()

    # Enrichissement géographique optionnel
    if mapping_path:
        df_mapping = pd.read_csv(mapping_path)
        df = df.merge(
            df_mapping[["LocationID", "Borough"]],
            left_on='PULocationID',
            right_on='LocationID',
            how='left'
        )

    # Feature engineering temporel
    df['tpep_pickup_datetime'] = pd.to_datetime(df['tpep_pickup_datetime'])
    df['hour'] = df['tpep_pickup_datetime'].dt.hour
    df['day_of_week'] = df['tpep_pickup_datetime'].dt.dayofweek
    df['day_of_week_id'] = df['tpep_pickup_datetime'].dt.day

    # Encodage des variables catégorielles
    categorical_cols = ['VendorID', 'PULocationID', 'DOLocationID']
    for col in categorical_cols:
        df[col] = df[col].astype('category')

    if 'Borough' in df.columns:
        df['Borough'] = df['Borough'].astype('category')
        df['borough_id'] = df['Borough'].cat.codes
    else:
        df['borough_id'] = 0

    return df


def train_xgboost_model(df):
    """Entraîne un modèle de régression XGBoost pour la prédiction du prix.

    Le modèle prédit le montant total d'une course de taxi à partir
    de caractéristiques spatiales, temporelles et contextuelles.

    Parameters
    ----------
    df : pandas.DataFrame
        Dataset prétraité contenant les features et la variable cible.

    Returns
    -------
    model : xgboost.XGBRegressor
        Modèle XGBoost entraîné.

    rmse : float
        Root Mean Squared Error calculé sur l'échantillon de test.
    """
    features = [
        'VendorID', 'trip_distance', 'PULocationID', 'DOLocationID',
        'hour', 'day_of_week', 'day_of_week_id',
        'borough_id', 'passenger_count'
    ]

    X = df[features]
    y = df['total_amount']

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )
    print('\nSizes:')
    print(f'X_train : {len(X_train)}')
    print(f'X_test : {len(X_test)}')

    model = xgb.XGBRegressor(
        n_estimators=100,
        max_depth=6,
        learning_rate=0.1,
        enable_categorical=True,
        tree_method="hist"
    )

    model.fit(X_train, y_train)

    predictions = model.predict(X_test)
    rmse = np.sqrt(mean_squared_error(y_test, predictions))

    return model, rmse


if __name__ == "__main__":
    # Paramètres
    MINIO_URL = "http://localhost:9000"
    BUCKET = "datalake"
    FILE = "nyc_raw/yellow_oct_2025.parquet"
    ZONES_PATH = "../ex03_sql_table_creation/taxi_zones.csv"

    print("--- Démarrage du pipeline ML ---")
    try:
        raw_data = load_data_from_minio(MINIO_URL, BUCKET, FILE)
        validate_data(raw_data)
        processed_data = preprocess_data(raw_data, ZONES_PATH)
        model, model_rmse = train_xgboost_model(processed_data)
        # Sauvegarde
        model.save_model("taxi_model.json")
        print(f"Modèle entraîné avec succès. RMSE : {model_rmse:.2f}")
    except Exception as e:
        print(f"Erreur lors de l'exécution : {e}")
