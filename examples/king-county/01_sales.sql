-- 01: King County house sales (Seattle area), May 2014 - May 2015
--
-- 21,613 real sales from OpenML dataset 42092 (CC0), the usual Kaggle columns:
-- the listing (size, rooms, grade, ...), the place (lat/long, zipcode) and the
-- date. sqft_living15/sqft_lot15 are the 15 nearest neighbours' sizes.

CREATE EXTENSION IF NOT EXISTS postgis;

DROP TABLE IF EXISTS kc_raw, kc_sales CASCADE;
CREATE TABLE kc_raw (
    parcel_id bigint, date text, price float8, bedrooms int, bathrooms float8,
    sqft_living int, sqft_lot int, floors float8, waterfront int, view int,
    condition int, grade int, sqft_above int, sqft_basement int, yr_built int,
    yr_renovated int, zipcode int, lat float8, long float8,
    sqft_living15 int, sqft_lot15 int
);
\copy kc_raw FROM 'data/house_sales.csv' WITH (FORMAT csv)

-- One row per sale: a parcel sold twice in the year has two rows
CREATE TABLE kc_sales AS
SELECT row_number() OVER (ORDER BY date, parcel_id)::int AS sale_id,
       parcel_id,
       to_date(left(date, 8), 'YYYYMMDD') AS sold_on,
       price, bedrooms, bathrooms, sqft_living, sqft_lot, floors, waterfront, view,
       condition, grade, sqft_above, sqft_basement, yr_built, yr_renovated, zipcode,
       lat, long, sqft_living15, sqft_lot15,
       round((price / sqft_living)::numeric, 1)::float8 AS price_per_sqft,
       ST_SetSRID(ST_MakePoint(long, lat), 4326)::geography AS location
FROM kc_raw;
ALTER TABLE kc_sales ADD PRIMARY KEY (sale_id);
CREATE INDEX ON kc_sales USING gist (location);
DROP TABLE kc_raw;

-- The house as a listing shows it: no price, no place
CREATE VIEW kc_listing AS
SELECT sale_id, bedrooms, bathrooms, sqft_living, sqft_lot, floors, waterfront,
       condition, grade, sqft_basement, yr_built
FROM kc_sales;

SELECT count(*) AS sales, count(DISTINCT parcel_id) AS parcels,
       min(sold_on) AS first, max(sold_on) AS last, round(avg(price)) AS mean_price
FROM kc_sales;
