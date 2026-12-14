-- 02: house types by unsupervised clustering (pg_augur)
--
-- KMeans on the listing, standardised; never on the price or the place, so the
-- type says nothing about any price and fitting it on every sale is fine.

CREATE EXTENSION IF NOT EXISTS pg_augur;

SELECT action, algorithm, metrics
FROM pgaugur.experiment($augur$
experiment kc_house_types {
    data: kc_listing
    task: clustering
    ignore: sale_id
    pipeline { scale standard }
    create kmeans n_clusters 4
}
$augur$);

ALTER TABLE kc_sales DROP COLUMN IF EXISTS house_type;
ALTER TABLE kc_sales ADD COLUMN house_type int;
UPDATE kc_sales s
SET house_type = p.prediction::float8::int
FROM pgaugur.predict_batch('kc_house_types', 'kc_listing', 'sale_id') p
WHERE s.sale_id = p.id::int;

SELECT house_type, count(*) AS sales, round(avg(sqft_living)) AS sqft,
       round(avg(sqft_lot)) AS lot, round(avg(grade), 1) AS grade,
       round(avg(yr_built)) AS built, round(avg(waterfront) * 100) AS waterfront_pct,
       round(avg(price)) AS price
FROM kc_sales GROUP BY house_type ORDER BY sqft;
