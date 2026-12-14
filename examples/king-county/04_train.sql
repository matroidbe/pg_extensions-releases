-- 04: does it help? Three price models (pg_augur, XGBoost on log price), two splits
--
--   listing   the usual King County columns: listing, lat/long, zipcode, date
--   nearby    + comparable sales, all types mixed
--   same      + comparable sales of the same house type
--
--   random    a random quarter of the sales is the test set
--   latest    the last quarter by sale date is (split ... by: sale_day): the
--             model prices sales after the ones it learned from, as it will
--             in use; cross-validation folds follow the same order
--
-- pg_feature's matrix holds only generated features, so the sale's own columns
-- (and the price, the label) are joined back here.

DROP TABLE IF EXISTS kc_listing_train, kc_nearby_train, kc_same_train CASCADE;

CREATE TABLE kc_listing_train AS
SELECT sale_id, price, bedrooms::float8, bathrooms, sqft_living::float8, sqft_lot::float8,
       floors, waterfront::float8, view::float8, condition::float8, grade::float8,
       sqft_above::float8, sqft_basement::float8, yr_built::float8, yr_renovated::float8,
       zipcode::float8, lat, long, sqft_living15::float8, sqft_lot15::float8,
       (sold_on - DATE '2014-05-01')::float8 AS sale_day
FROM kc_sales;

-- The listing plus every feature, or every feature but the same-type ones
DO $$
DECLARE all_cols text; mix_cols text;
BEGIN
    SELECT string_agg(format('f.%I::float8 AS %I', column_name, column_name), ', ' ORDER BY ordinal_position),
           string_agg(format('f.%I::float8 AS %I', column_name, column_name), ', ' ORDER BY ordinal_position)
             FILTER (WHERE column_name NOT LIKE '%SAME%')
    INTO all_cols, mix_cols
    FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'kc_features_train' AND column_name <> 'sale_id';

    EXECUTE format('CREATE TABLE kc_nearby_train AS SELECT l.*, %s
                    FROM kc_listing_train l JOIN kc_features_train f USING (sale_id)', mix_cols);
    EXECUTE format('CREATE TABLE kc_same_train AS SELECT l.*, s.house_type::float8 AS house_type, %s
                    FROM kc_listing_train l JOIN kc_features_train f USING (sale_id)
                    JOIN kc_sales s USING (sale_id)', all_cols);
END $$;

DROP TABLE IF EXISTS kc_results;
CREATE TABLE kc_results (split text, model text, metrics jsonb);

DO $$
DECLARE sp text; m text;
BEGIN
    FOREACH sp IN ARRAY ARRAY['random', 'latest'] LOOP
        FOREACH m IN ARRAY ARRAY['listing', 'nearby', 'same'] LOOP
            INSERT INTO kc_results
            SELECT sp, m, metrics FROM pgaugur.experiment(format($augur$
experiment kc_%1$s_%2$s {
    data: kc_%1$s_train
    target: price
    task: regression
    ignore: sale_id
    target_transform: log1p
    split test: 0.25, seed: 7%3$s
    pipeline { impute median }
    create xgboost_reg
}
$augur$, m, sp, CASE sp WHEN 'latest' THEN ', by: sale_day' ELSE '' END))
            WHERE action = 'create';
        END LOOP;
    END LOOP;
END $$;

SELECT split, model,
       round((metrics->>'MAE')::numeric) AS mae,
       round((metrics->>'RMSE')::numeric) AS rmse,
       round((metrics->>'R2')::numeric, 3) AS r2,
       round(100 * ((metrics->>'MAE')::numeric
             / first_value((metrics->>'MAE')::numeric) OVER w - 1), 1) AS mae_vs_listing
FROM kc_results
WINDOW w AS (PARTITION BY split ORDER BY array_position(ARRAY['listing', 'nearby', 'same'], model))
ORDER BY split DESC, array_position(ARRAY['listing', 'nearby', 'same'], model);
