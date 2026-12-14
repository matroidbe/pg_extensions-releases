-- 03: comparable sales nearby (pg_feature)
--
-- Each house is compared with the other houses within 500 m, and with those of
-- its own type (same_columns => house_type). One cutoff per sale, at the sale:
-- a house only sees sales before its own, which is all you know when you price
-- it. The house itself is never its own neighbour.

CREATE EXTENSION IF NOT EXISTS pg_feature;

SELECT pgft.set_time_index('houses', 'sold_at');
SELECT pgft.add_spatial_relationship('houses', 'location', 'houses', 'location', 500);

DROP TABLE IF EXISTS sale_cutoffs CASCADE;
CREATE TABLE sale_cutoffs AS SELECT id, sold_at AS cutoff_time FROM houses;

-- No transforms of the house's own columns: `absolute` would copy its price,
-- the label, into the features. Its other columns are joined back in step 04.
-- Its neighbours' prices (and price per m2) are fine: never its own.
SELECT * FROM pgft.synthesize_features(
    project_name       := 'house_prices',
    target_table       := 'houses',
    target_id          := 'id',
    cutoff_times_table := 'sale_cutoffs',
    windows            := ARRAY['365 days'],
    agg_primitives     := ARRAY['count', 'mean', 'median'],
    trans_primitives   := ARRAY[]::text[],
    max_depth          := 1,
    same_columns       := ARRAY['house_type'],
    output_name        := 'house_features',
    if_exists          := 'replace'
);

-- The feature from the question, for one villa
SELECT h.id, h.house_type, h.price,
       h.price_per_m2,
       f."houses_WITHIN_500m_MEAN_price_per_m2_SAME_house_type" AS same_type_nearby,
       f."houses_WITHIN_500m_COUNT_SAME_house_type"             AS same_type_sales,
       f."houses_WITHIN_500m_MEAN_price_per_m2"                 AS all_types_nearby
FROM houses h JOIN house_features_train f USING (id)
WHERE h.house_type = (SELECT house_type FROM houses ORDER BY size_m2 DESC LIMIT 1)
ORDER BY h.sold_at DESC LIMIT 5;
