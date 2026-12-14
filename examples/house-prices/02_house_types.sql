-- 02: house types by unsupervised clustering (pg_augur)
--
-- KMeans on the listing (size, rooms, garden), standardised. Not on price: the
-- type feeds features that predict price, and a type computed from the price
-- would hand the model the answer. Fitting on every house is fine for the same
-- reason: the clustering never sees a price.

CREATE EXTENSION IF NOT EXISTS pg_augur;

SELECT action, algorithm, metrics
FROM pgaugur.experiment($augur$
experiment house_types {
    data: house_listing
    task: clustering
    ignore: id
    pipeline { scale standard }
    create kmeans n_clusters 3
}
$augur$);

-- Every house gets its cluster
ALTER TABLE houses DROP COLUMN IF EXISTS house_type;
ALTER TABLE houses ADD COLUMN house_type INT;
UPDATE houses h
SET house_type = p.prediction::float8::int
FROM pgaugur.predict_batch('house_types', 'house_listing', 'id') p
WHERE h.id = p.id::int;

-- What the clusters look like
SELECT house_type, count(*) AS houses, round(avg(size_m2)) AS avg_m2,
       round(avg(rooms), 1) AS avg_rooms, round(avg(garden_m2)) AS avg_garden
FROM houses GROUP BY house_type ORDER BY avg_m2;
