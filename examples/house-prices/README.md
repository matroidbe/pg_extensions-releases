# House prices from comparable sales

Predict what a house sells for from its listing **and** from what houses of the same type sold
for nearby, shortly before. That second part is how a valuer works, and on data where location
matters street by street it is the strongest predictor there is.

The steps, all in PostgreSQL:

| Step | Extension | What it does |
|------|-----------|--------------|
| `01_houses.sql` | PostGIS | 3,000 synthetic sales; the house *type* is not stored |
| `02_house_types.sql` | pg_augur | KMeans on the listing (size, rooms, garden) → `houses.house_type` |
| `03_features.sql` | pg_feature | comparable sales within 500 m, all types and same type, as of each sale |
| `04_train.sql` | pg_augur | three XGBoost price models on the same split, and what the best one uses |

```bash
PGDATABASE=houses ./run.sh      # or run the four files in order with psql
```

## The data

Synthetic, so the answer is known (`01_houses.sql`). A price is

```
size × price per m² of its type × neighbourhood premium
     × street-level effect for its type × market trend (+6%/year) × noise (±8%)
```

The street-level effect comes from 300 random "micro-markets", each with its own premium per
house type, fading over ~300 m: a street can be prized for villas and not for flats. Across the
houses it has a standard deviation of about 19%. The listing never says which type a house is.

## Results

Hold-out of 25% (`split test: 0.25, seed: 7`), XGBoost with default settings:

| Model | Features | RMSE | R² |
|-------|----------|-----:|---:|
| `price_listing` | size, rooms, garden, year built, coordinates, sale date | 79,264 | 0.881 |
| `price_nearby` | + sales within 500 m, all types mixed | 82,157 | 0.872 |
| `price_same` | + sales within 500 m **of the same type** | **72,460** | **0.900** |

With seeds 11 and 23 the same-type model is again best (RMSE −14% and −13% against the listing
model), while mixing all types changes the error by between −5% and +4%. How much it gains on your
data depends on how local and how type-specific prices are there.

## What made the difference

Same split (seed 7), changing one thing at a time:

| Variant | RMSE | R² |
|---------|-----:|---:|
| listing only | 79,264 | 0.881 |
| + same type within 500 m, raw prices only | 74,930 | 0.893 |
| + same type within 500 m, prices and price per m² | **72,460** | **0.900** |
| + same type within **1 km**, prices and price per m² | 86,918 | 0.857 |

- **Same type, not just nearby.** The mean of all houses nearby mixes flats and villas and did
  not help. `same_columns => '{house_type}'` restricts the comparables to the house's own cluster
  (`houses_WITHIN_500m_MEAN_price_per_m2_SAME_house_type`), next to how many there were
  (`houses_WITHIN_500m_COUNT_SAME_house_type`).
- **The radius matters most.** At 1 km the comparables average over several micro-markets and
  the model gets *worse* than without them. Match the radius to the scale at which prices vary;
  try a few (one spatial relationship each) and keep what validates.
- **Price per m²** compares like with like, a further step over raw prices.

## Leakage, and how each step avoids it

- **The clustering never sees the price** (`house_listing` has size, rooms and garden only), so
  fitting it on all houses tells the model nothing about any price.
- **One cutoff per sale, at the sale** (`sale_cutoffs`): a house's comparables are the sales
  before its own, which is what you know when you price it. `house_features_live` computes the
  same features as of now, for houses on the market.
- **A house is never its own comparable**: pg_feature leaves the row out when a spatial
  relationship points at its own table.
- **No transforms of the house's own columns** (`trans_primitives := ARRAY[]::text[]`): the
  default `absolute` transform would copy the price, the label, into the features. The listing
  columns are joined back in `04_train.sql`; the price only as the target.
- `price_per_m2` is computed from the price, which is fine for neighbours and only for them:
  pg_feature never copies a target column into the matrix.

## Prerequisites

PostgreSQL 18 with:

- **PostGIS** (3.x)
- **pg_feature 0.5.0** or later, from this repository (`cargo pgrx install` in
  `extensions/pg_feature`)
- **pg_augur 0.5.0** or later with clustering support (matroidbe/augur#95), from the augur repository (`./test.sh`
  in `extensions/pg_augur` shows the install, including copying `libxgboost.so` next to
  `pg_augur.so`)

The four steps take about 25 seconds together.
