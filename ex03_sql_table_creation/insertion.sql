-- Exercice 3 - insertion.sql

INSERT INTO dim_vendor(vendor_id, vendor_name) VALUES
(1, 'Creative Mobile Technologies, LLC'),
(2, 'Curb Mobility, LLC'),
(6, 'Myle Technologies Inc'),
(7, 'Helix')
ON CONFLICT (vendor_id) DO NOTHING;

INSERT INTO dim_rate_code(rate_code_id, rate_code_name) VALUES
(1, 'Standard rate'),
(2, 'JFK'),
(3, 'Newark'),
(4, 'Nassau or Westchester'),
(5, 'Negotiated fare'),
(6, 'Group ride'),
(99, 'Unknown')
ON CONFLICT (rate_code_id) DO NOTHING;


INSERT INTO dim_payment_type(payment_type_id, payment_type_name) VALUES
(0, 'Flex Fare trip'),
(1, 'Credit card'),
(2, 'Cash'),
(3, 'No charge'),
(4, 'Dispute'),
(5, 'Unknown'),
(6, 'Voided trip')
ON CONFLICT (payment_type_id) DO NOTHING;


INSERT INTO dim_borough(borough_name) VALUES
('Manhattan'),
('Queens'),
('Brooklyn'),
('Bronx'),
('Staten Island'),
('EWR'),
('Unknown')
ON CONFLICT (borough_name) DO NOTHING;

INSERT INTO dim_zone(location_id, zone_name, service_zone, borough_id)
SELECT 1, 'Newark Airport', 'EWR', b.borough_id
FROM dim_borough b WHERE b.borough_name = 'EWR'
ON CONFLICT (location_id) DO NOTHING;
