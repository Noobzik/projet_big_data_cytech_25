import os
import math
import pandas as pd
from sqlalchemy import create_engine

from sklearn.model_selection import train_test_split
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LinearRegression, Ridge
from sklearn.metrics import mean_squared_error

def get_engine():
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    db   = os.getenv("DB_NAME", "spark")
    user = os.getenv("DB_USER", "spark")
    pwd  = os.getenv("DB_PASS", "spark")
    return create_engine(f"postgresql+psycopg://{user}:{pwd}@{host}:{port}/{db}")

def load_data(engine, limit=None) -> pd.DataFrame:
    q = """
    SELECT
      f.total_amount,
      f.trip_distance,
      f.passenger_count,
      f.vendor_id,
      f.rate_code_id,
      f.payment_type_id,
      d.day_of_week,
      t.hour
    FROM fact_trip f
    JOIN dim_date d ON d.date_id = f.pickup_date_id
    JOIN dim_time t ON t.time_id = f.pickup_time_id
    WHERE f.total_amount IS NOT NULL
      AND f.total_amount > 0
      AND f.trip_distance IS NOT NULL
      AND f.trip_distance > 0
      AND f.passenger_count IS NOT NULL
      AND f.passenger_count >= 0
    """
    if limit is not None:
        q += f" LIMIT {int(limit)}"
    return pd.read_sql(q, engine)

def rmse(y_true, y_pred) -> float:
    return math.sqrt(mean_squared_error(y_true, y_pred))

def main():
    engine = get_engine()
    df = load_data(engine)

    target = "total_amount"
    y = df[target]
    X = df.drop(columns=[target])

    num_cols = ["trip_distance", "passenger_count", "hour"]
    cat_cols = ["vendor_id", "rate_code_id", "payment_type_id", "day_of_week"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )

    numeric_pipe = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler())
    ])

    categorical_pipe = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("onehot", OneHotEncoder(handle_unknown="ignore"))
    ])

    preproc = ColumnTransformer(
        transformers=[
            ("num", numeric_pipe, num_cols),
            ("cat", categorical_pipe, cat_cols),
        ]
    )

    models = {
        "LinearRegression": LinearRegression(),
        "Ridge(alpha=1.0)": Ridge(alpha=1.0, random_state=42),
    }

    results = []
    for name, model in models.items():
        pipe = Pipeline(steps=[
            ("preproc", preproc),
            ("model", model)
        ])
        pipe.fit(X_train, y_train)
        pred = pipe.predict(X_test)
        score = rmse(y_test, pred)
        results.append((name, score))
        print(f"{name} RMSE = {score:.4f}")

    best = min(results, key=lambda x: x[1])
    print(f"\nBEST = {best[0]} (RMSE={best[1]:.4f})")

if __name__ == "__main__":
    main()