-- 01: a synthetic housing market
--
-- 3,000 sales over two years in four neighbourhoods. Each house is a flat, a
-- terraced house or a villa, but that type is NOT stored: only what you would
-- see in a listing (size, rooms, garden, year built) and where it is.
--
-- The price of a house is
--   size x price per m2 of its type x neighbourhood premium
--        x a street-level effect for its type x market trend x noise
-- The street-level effect comes from 300 random "micro-markets", each with its
-- own premium per house type that fades over a few hundred metres: a street can
-- be prized for villas and not for flats. Coordinates alone say little about
-- that; what houses of the same type sold for nearby says a lot.

CREATE EXTENSION IF NOT EXISTS postgis;

DROP TABLE IF EXISTS houses CASCADE;
CREATE TABLE houses (
    id          INT PRIMARY KEY,
    location    geography(Point, 4326) NOT NULL,
    size_m2     NUMERIC NOT NULL,
    rooms       INT NOT NULL,
    garden_m2   NUMERIC NOT NULL,
    year_built  INT NOT NULL,
    sold_at     TIMESTAMPTZ NOT NULL,
    price       NUMERIC NOT NULL,
    -- what valuers compare: a 350 m2 villa and a 200 m2 villa next door say
    -- little about each other's price, much about each other's price per m2
    price_per_m2 NUMERIC GENERATED ALWAYS AS (round(price / size_m2)) STORED
);

SELECT setseed(0.42);

DROP TABLE IF EXISTS micro_markets;
CREATE TABLE micro_markets AS
SELECT m AS id,
       ST_SetSRID(ST_MakePoint(4.27 + random() * 0.21, 50.81 + random() * 0.09), 4326)::geography
         AS location,
       (random() - 0.5) * 1.2 AS premium_flat,
       (random() - 0.5) * 1.2 AS premium_terraced,
       (random() - 0.5) * 1.2 AS premium_villa
FROM generate_series(1, 300) m;

WITH draws AS (
    SELECT i,
           i % 4 AS hood,
           random() AS u_type,
           random() AS u_size, random() AS u_rooms, random() AS u_garden,
           random() AS u_year, random() AS u_lon, random() AS u_lat,
           random() AS u_day,  random() AS u_noise
    FROM generate_series(1, 3000) i
),
hoods AS (
    SELECT * FROM (VALUES
        (0, 4.352, 50.846, 1.30),   -- centre
        (1, 4.402, 50.828, 1.00),
        (2, 4.300, 50.878, 0.80),
        (3, 4.448, 50.866, 1.10)
    ) AS h(hood, lon, lat, premium)
),
houses_drawn AS (
    SELECT d.i, h.premium,
           CASE WHEN d.u_type < 0.5 THEN 'flat'
                WHEN d.u_type < 0.8 THEN 'terraced'
                ELSE 'villa' END AS kind,
           h.lon + (d.u_lon - 0.5) * 0.04 AS lon,
           h.lat + (d.u_lat - 0.5) * 0.025 AS lat,
           d.u_size, d.u_rooms, d.u_garden, d.u_year, d.u_day, d.u_noise
    FROM draws d JOIN hoods h USING (hood)
),
attributes AS (
    SELECT i, premium, kind, lon, lat, u_day, u_noise,
           round(CASE kind WHEN 'flat'     THEN 55 + 40 * u_size
                           WHEN 'terraced' THEN 100 + 60 * u_size
                           ELSE 200 + 150 * u_size END) AS size_m2,
           CASE kind WHEN 'flat'     THEN 1 + floor(3 * u_rooms)
                     WHEN 'terraced' THEN 3 + floor(3 * u_rooms)
                     ELSE 5 + floor(4 * u_rooms) END::int AS rooms,
           round(CASE kind WHEN 'flat'     THEN 0
                           WHEN 'terraced' THEN 20 + 100 * u_garden
                           ELSE 400 + 1600 * u_garden END) AS garden_m2,
           (1930 + floor(90 * u_year))::int AS year_built,
           '2023-01-01'::timestamptz + floor(730 * u_day) * interval '1 day' AS sold_at
    FROM houses_drawn
)
INSERT INTO houses (id, location, size_m2, rooms, garden_m2, year_built, sold_at, price)
SELECT i, g, size_m2, rooms, garden_m2, year_built, sold_at,
       round((size_m2
             * CASE kind WHEN 'flat' THEN 3500 WHEN 'terraced' THEN 2800 ELSE 2600 END
             * premium
             -- street level, for this type of house
             * greatest(0.5, 1 + street.effect)
             -- the market rises 6% a year
             * (1 + 0.06 * EXTRACT(EPOCH FROM sold_at - '2023-01-01') / (365.25 * 86400))
             * (0.92 + 0.16 * u_noise))::numeric,
             -3)
FROM attributes,
     LATERAL (SELECT ST_SetSRID(ST_MakePoint(lon, lat), 4326)::geography AS g) p,
     LATERAL (
         SELECT coalesce(sum(CASE kind WHEN 'flat' THEN m.premium_flat
                                       WHEN 'terraced' THEN m.premium_terraced
                                       ELSE m.premium_villa END
                             * exp(-power(ST_Distance(m.location, p.g) / 300, 2))), 0) AS effect
         FROM micro_markets m
         WHERE ST_DWithin(m.location, p.g, 1200)
     ) street;

-- What a clustering is allowed to see: the listing, never the price
CREATE VIEW house_listing AS
SELECT id, size_m2::float8 AS size_m2, rooms::float8 AS rooms,
       garden_m2::float8 AS garden_m2
FROM houses;
