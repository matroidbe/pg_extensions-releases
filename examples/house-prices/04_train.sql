-- 04: does it help? Three price models (pg_augur, XGBoost), same split
--
--   listing   size, rooms, garden, year built, coordinates, sale date
--   nearby    + sales within 1 km, all types mixed
--   same      + sales within 1 km of the same house type
--
-- pg_feature's matrix holds only generated features, so the house's own
-- columns (and the price, the label) are joined back here.

DROP TABLE IF EXISTS house_listing_train, house_nearby_train, house_same_train CASCADE;

CREATE TABLE house_listing_train AS
SELECT id, price::float8 AS price, size_m2::float8 AS size_m2, rooms::float8 AS rooms,
       garden_m2::float8 AS garden_m2, year_built::float8 AS year_built,
       ST_X(location::geometry) AS lon, ST_Y(location::geometry) AS lat,
       EXTRACT(EPOCH FROM sold_at - '2023-01-01') / 86400 AS sale_day
FROM houses;

-- The listing plus every feature, or every feature but the same-type ones
DO $$
DECLARE
    all_cols  text;
    mix_cols  text;
BEGIN
    SELECT string_agg(format('f.%I::float8 AS %I', column_name, column_name), ', ' ORDER BY ordinal_position),
           string_agg(format('f.%I::float8 AS %I', column_name, column_name), ', ' ORDER BY ordinal_position)
             FILTER (WHERE column_name NOT LIKE '%SAME%')
    INTO all_cols, mix_cols
    FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'house_features_train' AND column_name <> 'id';

    EXECUTE format('CREATE TABLE house_nearby_train AS SELECT l.*, %s
                    FROM house_listing_train l JOIN house_features_train f USING (id)', mix_cols);
    EXECUTE format('CREATE TABLE house_same_train AS SELECT l.*, %s
                    FROM house_listing_train l JOIN house_features_train f USING (id)', all_cols);
END $$;

CREATE TEMP TABLE results (model text, metrics jsonb);

INSERT INTO results SELECT 'listing', metrics FROM pgaugur.experiment($augur$
experiment price_listing {
    data: house_listing_train
    target: price
    task: regression
    ignore: id
    split test: 0.25, seed: 7
    pipeline { impute median }
    create xgboost_reg
}
$augur$) WHERE action = 'create';

INSERT INTO results SELECT 'nearby', metrics FROM pgaugur.experiment($augur$
experiment price_nearby {
    data: house_nearby_train
    target: price
    task: regression
    ignore: id
    split test: 0.25, seed: 7
    pipeline { impute median }
    create xgboost_reg
}
$augur$) WHERE action = 'create';

INSERT INTO results SELECT 'same', metrics FROM pgaugur.experiment($augur$
experiment price_same {
    data: house_same_train
    target: price
    task: regression
    ignore: id
    split test: 0.25, seed: 7
    pipeline { impute median }
    create xgboost_reg
}
$augur$) WHERE action = 'create';

SELECT * FROM results;

