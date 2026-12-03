-- Seeded demo source tables (synthetic data only). Each has an updated_at watermark column.
SET search_path = source_demo;

CREATE TABLE properties (
  property_id text PRIMARY KEY, property_name text, property_type text, status text, city text, country text,
  gross_area_sqm numeric, net_area_sqm numeric, year_built int, updated_at timestamptz NOT NULL
);
INSERT INTO properties
SELECT 'P' || (100 + g), 'Demo Tower ' || g,
       (ARRAY['residential','commercial','mixed_use'])[1 + g % 3], (ARRAY['active','planned'])[1 + g % 2],
       (ARRAY['Springfield','Riverton','Lakeside'])[1 + g % 3], (ARRAY['US','GB','AE'])[1 + g % 3],
       5000 + g * 100, 4200 + g * 80, 1990 + g % 30, timestamptz '2024-06-01' + g * interval '1 minute'
FROM generate_series(1, 40) g;

CREATE TABLE units (
  property_id text, unit_id text, unit_type text, floor int, bedrooms int, bathrooms numeric,
  carpet_area numeric, built_up_area numeric, area_unit text, status text, list_price numeric, currency text,
  updated_at timestamptz NOT NULL, PRIMARY KEY (property_id, unit_id)
);
INSERT INTO units
SELECT 'P' || (101 + g % 40), 'U' || lpad((g / 40 + 1)::text, 3, '0'),
       (ARRAY['studio','1br','2br','3br'])[1 + g % 4], g % 30, g % 4, 1 + g % 2,
       40 + g % 90, 50 + g % 90 + 12, 'sqm', (ARRAY['available','occupied','reserved','sold'])[1 + g % 4],
       250000 + (g % 50) * 10000, 'AED', timestamptz '2024-06-01' + g * interval '1 minute'
FROM generate_series(0, 1999) g;

CREATE TABLE rent_roll (
  property_id text, unit_id text, lease_id text, tenant_name text, tenant_email text, tenant_phone text,
  status text, lease_start date, lease_end date, monthly_rent numeric, currency text, reporting_date date,
  updated_at timestamptz NOT NULL
);
INSERT INTO rent_roll
SELECT 'P' || (201 + g % 4), 'A-' || (100 + g), 'LE' || (500 + g),
       (ARRAY['Asha','Kiran','Alex','Priya','Omar','Lena'])[1 + g % 6] || ' ' ||
       (ARRAY['Rao','Morgan','Patel','Haddad','Novak','Silva'])[1 + (g / 6) % 6],
       'tenant' || g || '@example.com', '+44 7700 900' || lpad((g % 1000)::text, 3, '0'),
       'occupied', date '2023-07-01' + (g % 200), date '2023-07-01' + (g % 200) + 364, 15000 + (g % 30) * 1000,
       'INR', date '2024-11-30', timestamptz '2024-06-01' + g * interval '1 minute'
FROM generate_series(0, 499) g;

CREATE TABLE bookings (
  booking_id text PRIMARY KEY, property_id text, unit_id text, buyer_name text, buyer_email text,
  buyer_phone text, passport_no text, booking_date date, sale_value numeric, currency text, payment_plan text,
  status text, updated_at timestamptz NOT NULL
);
INSERT INTO bookings
SELECT 'BK' || (1000 + g), 'P' || (301 + g % 3), 'U' || (100 + g),
       (ARRAY['Mateo','Yuki','Sofia','Daniel','Amara','Noah'])[1 + g % 6] || ' ' ||
       (ARRAY['Tanaka','Okafor','Schmidt','Rossi','Kumar','Larsen'])[1 + (g / 6) % 6],
       'buyer' || g || '@example.com', '+44 7700 900' || lpad((g % 1000)::text, 3, '0'),
       'X' || lpad((g * 7919 % 10000000)::text, 7, '0'), date '2024-01-01' + (g % 300),
       300000 + (g % 100) * 10000, 'USD', (ARRAY['full_payment','construction_linked','time_linked'])[1 + g % 3],
       (ARRAY['booked','reserved','agreement_signed'])[1 + g % 3], timestamptz '2024-06-01' + g * interval '1 minute'
FROM generate_series(0, 299) g;

GRANT SELECT ON ALL TABLES IN SCHEMA source_demo TO rda_reader;
