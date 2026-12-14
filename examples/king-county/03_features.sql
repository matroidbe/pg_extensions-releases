-- 03: comparable sales nearby (pg_feature)
--
-- Every sale is priced on its own date (one cutoff per sale) from the sales
-- before it within 500 m and 1.5 km: all types, and its own type
-- (same_columns => house_type). Only the date of a sale is recorded, and a
-- sale is public once registered, so a sale becomes known the day after it:
-- known_after => '1 day' keeps sales of the same day out of each other's
-- features. A sale is never its own comparable; an earlier sale of the same
-- parcel is, as a buyer would know it.

CREATE EXTENSION IF NOT EXISTS pg_feature;

SELECT pgft.set_time_index('kc_sales', 'sold_on', known_after => '1 day');
SELECT pgft.remove_spatial_relationship(id) FROM pgft.list_spatial_relationships()
WHERE table_name = 'kc_sales';
SELECT pgft.add_spatial_relationship('kc_sales', 'location', 'kc_sales', 'location', 500);
SELECT pgft.add_spatial_relationship('kc_sales', 'location', 'kc_sales', 'location', 1500);

DROP TABLE IF EXISTS kc_cutoffs CASCADE;
CREATE TABLE kc_cutoffs AS SELECT sale_id, sold_on::timestamptz AS cutoff_time FROM kc_sales;

-- No transforms of the sale's own columns (they would copy its price, the
-- label); its listing columns are joined back in step 04. The neighbours'
-- prices are fine: never its own. Of the neighbours, what a valuer looks at:
-- price, price per sqft, size and grade; the rest is ignored.
SELECT feature_count FROM pgft.synthesize_features(
    project_name       := 'kc',
    target_table       := 'kc_sales',
    target_id          := 'sale_id',
    cutoff_times_table := 'kc_cutoffs',
    windows            := ARRAY['90 days'],
    agg_primitives     := ARRAY['count', 'mean', 'median'],
    trans_primitives   := ARRAY[]::text[],
    max_depth          := 1,
    ignore_columns     := ARRAY(SELECT 'kc_sales.' || c FROM unnest(ARRAY[
                              'parcel_id', 'bedrooms', 'bathrooms', 'sqft_lot', 'floors',
                              'waterfront', 'view', 'condition', 'sqft_above', 'sqft_basement',
                              'yr_built', 'yr_renovated', 'zipcode', 'lat', 'long',
                              'sqft_living15', 'sqft_lot15']) c),
    same_columns       := ARRAY['house_type'],
    output_name        := 'kc_features',
    if_exists          := 'replace'
);

-- How many comparables a sale has
SELECT round(avg("kc_sales_WITHIN_500m_COUNT"), 1) AS nearby_500m,
       round(avg("kc_sales_WITHIN_500m_COUNT_SAME_house_type"), 1) AS same_type_500m,
       round(100 * avg(("kc_sales_WITHIN_500m_COUNT_SAME_house_type" > 0)::int)) AS pct_with_same_type
FROM kc_features_train;
