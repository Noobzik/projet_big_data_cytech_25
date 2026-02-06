-- Suppression des tables si elles existent (ordre inverse des dépendances)
DROP TABLE IF EXISTS fact_trips;
DROP TABLE IF EXISTS zones;
DROP TABLE IF EXISTS boroughs;

-- Dimension : Arrondissements
CREATE TABLE boroughs (
    id SERIAL PRIMARY KEY,
    name VARCHAR(50)
);

-- Dimension : Zones (Flocon : liée à boroughs)
CREATE TABLE zones (
    id INT PRIMARY KEY,
    zone_name VARCHAR(100),
    borough_id INT REFERENCES boroughs(id)
);

-- Table de Faits : Les Courses (Le cœur du flocon)
CREATE TABLE fact_trips (
    vendor_id INT,
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    passenger_count INT,
    trip_distance FLOAT,
    pickup_zone_id INT REFERENCES zones(id),
    dropoff_zone_id INT REFERENCES zones(id),
    total_amount FLOAT
);