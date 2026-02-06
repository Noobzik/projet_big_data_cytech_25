import pytest
import pandas as pd
from train import validate_data, preprocess_data


def test_validate_data_missing_column():
    """
    Vérifie que l'absence de colonne lève une erreur.
    """
    df = pd.DataFrame({'trip_distance': [1.0]})  # Il manque total_amount
    with pytest.raises(ValueError):
        validate_data(df)


def test_preprocess_logic():
    """Vérifie que le prétraitement crée bien les colonnes temporelles."""
    df_dummy = pd.DataFrame({
        'tpep_pickup_datetime': ['2025-10-01 14:30:00'],
        'trip_distance': [2.5],
        'total_amount': [15.0],
        'VendorID': [1],
        'PULocationID': [100],
        'DOLocationID': [200],
        'passenger_count': [1]
    })
    
    processed = preprocess_data(df_dummy)
    assert 'hour' in processed.columns
    assert processed['hour'].iloc[0] == 14
    assert processed['VendorID'].dtype == 'category'


def test_distance_outlier_removal():
    """Vérifie que les distances > 40 sont supprimées."""
    df_outlier = pd.DataFrame({
        'tpep_pickup_datetime': ['2025-10-01 14:00:00'] * 2,
        'trip_distance': [1.0, 50.0], # 50.0 est un outlier
        'total_amount': [10.0, 20.0],
        'VendorID': [1, 1],
        'PULocationID': [1, 1],
        'DOLocationID': [1, 1]
    })
    processed = preprocess_data(df_outlier)
    assert len(processed) == 1