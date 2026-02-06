-- Exercice 3 - Data Warehouse (Snowflake)

DROP TABLE IF EXISTS fact_trip CASCADE;
DROP TABLE IF EXISTS dim_time CASCADE;
DROP TABLE IF EXISTS dim_date CASCADE;
DROP TABLE IF EXISTS dim_zone CASCADE;
DROP TABLE IF EXISTS dim_borough CASCADE;
DROP TABLE IF EXISTS dim_rate_code CASCADE;
DROP TABLE IF EXISTS dim_payment_type CASCADE;
DROP TABLE IF EXISTS dim_vendor CASCADE;


CREATE TABLE dim_vendor (
  vendor_id SMALLINT PRIMARY KEY,
  vendor_name TEXT NOT NULL
);

CREATE TABLE dim_rate_code (
  rate_code_id SMALLINT PRIMARY KEY,
  rate_code_name TEXT NOT NULL
);

CREATE TABLE dim_payment_type (
  payment_type_id SMALLINT PRIMARY KEY,
  payment_type_name TEXT NOT NULL
);


CREATE TABLE dim_borough (
  borough_id SMALLSERIAL PRIMARY KEY,
  borough_name TEXT NOT NULL UNIQUE
);

CREATE TABLE dim_zone (
  location_id INT PRIMARY KEY,
  zone_name TEXT NOT NULL,
  service_zone TEXT,
  borough_id SMALLINT REFERENCES dim_borough(borough_id)
);


CREATE TABLE dim_date (
  date_id INT PRIMARY KEY,
  full_date DATE NOT NULL UNIQUE,
  year SMALLINT NOT NULL,
  month SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
  day SMALLINT NOT NULL CHECK (day BETWEEN 1 AND 31),
  day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7)
);

CREATE TABLE dim_time (
  time_id INT PRIMARY KEY,
  hour SMALLINT NOT NULL CHECK (hour BETWEEN 0 AND 23),
  minute SMALLINT NOT NULL CHECK (minute BETWEEN 0 AND 59)
);


CREATE TABLE fact_trip (
  trip_id BIGSERIAL PRIMARY KEY,

  vendor_id SMALLINT REFERENCES dim_vendor(vendor_id),
  rate_code_id SMALLINT REFERENCES dim_rate_code(rate_code_id),
  payment_type_id SMALLINT REFERENCES dim_payment_type(payment_type_id),

  pickup_date_id INT NOT NULL REFERENCES dim_date(date_id),
  pickup_time_id INT NOT NULL REFERENCES dim_time(time_id),
  dropoff_date_id INT NOT NULL REFERENCES dim_date(date_id),
  dropoff_time_id INT NOT NULL REFERENCES dim_time(time_id),

  pu_location_id INT REFERENCES dim_zone(location_id),
  do_location_id INT REFERENCES dim_zone(location_id),

  passenger_count INT CHECK (passenger_count >= 0),
  trip_distance DOUBLE PRECISION CHECK (trip_distance >= 0),

  fare_amount DOUBLE PRECISION CHECK (fare_amount >= 0),
  extra DOUBLE PRECISION,
  tip_amount DOUBLE PRECISION CHECK (tip_amount >= 0),
  tolls_amount DOUBLE PRECISION CHECK (tolls_amount >= 0),
  total_amount DOUBLE PRECISION CHECK (total_amount >= 0),

  pickup_ts TIMESTAMP,
  dropoff_ts TIMESTAMP,

  CHECK (dropoff_ts IS NULL OR pickup_ts IS NULL OR dropoff_ts >= pickup_ts)
);


CREATE INDEX idx_fact_pickup_date ON fact_trip(pickup_date_id);
CREATE INDEX idx_fact_pu_location ON fact_trip(pu_location_id);
CREATE INDEX idx_fact_total_amount ON fact_trip(total_amount);
