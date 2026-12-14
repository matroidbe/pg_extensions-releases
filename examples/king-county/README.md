# King County: comparable sales on real data

The [house-prices](../house-prices/) example on real sales: 21,613 houses sold around Seattle
between May 2014 and May 2015 (the King County dataset, [OpenML 42092](https://www.openml.org/d/42092),
CC0). Does what similar houses sold for nearby, shortly before, improve a price model that
already knows the listing, the coordinates and the zipcode?

| Step | Extension | What it does |
|------|-----------|--------------|
| `01_sales.sql` | PostGIS | the sales, one row each, with a geography point; no house type in the data |
| `02_house_types.sql` | pg_augur | KMeans on the listing (size, lot, rooms, grade, age, …) → `kc_sales.house_type` |
| `03_features.sql` | pg_feature | comparable sales within 500 m and 1.5 km, all types and same type, as of each sale |
| `04_train.sql` | pg_augur | three XGBoost price models, under a random and a time split |

```bash
PGDATABASE=kc ./run.sh      # downloads the data on first run (2.5 MB) into data/
```

## Results

XGBoost with default settings on `log(price)`, scored in dollars on a quarter of the sales:

| Split | Model | MAE | RMSE | R² | MAE vs listing |
|-------|-------|----:|-----:|---:|---------------:|
| random | listing | 69,836 | 153,791 | 0.858 | |
| random | + nearby, all types | 71,273 | 158,278 | 0.850 | +2.1% |
| random | + nearby, same type | 70,841 | 151,876 | 0.862 | +1.4% |
| **latest** | listing | 73,529 | 128,259 | 0.875 | |
| **latest** | + nearby, all types | 73,365 | 130,147 | 0.871 | −0.2% |
| **latest** | + nearby, same type | **71,942** | **123,672** | **0.884** | **−2.2%** |

`listing` is the usual King County feature set: the listing, lat/long, zipcode, the sale date,
and `sqft_living15`/`sqft_lot15`, the sizes of the 15 nearest neighbours.

Holding out the latest 15%, 20% or 33% of the sales instead of 25%:

| Latest | + nearby, all types | + nearby, same type |
|-------:|--------------------:|--------------------:|
| 15% | MAE −4.0% | MAE **−6.2%** |
| 20% | MAE **−2.6%** | MAE −0.9% |
| 25% | MAE −0.2% | MAE **−2.2%** |
| 33% | MAE −4.7% | MAE **−5.7%** |

## What it shows

- **The split decides the answer.** Under a random split the comparables do not help: the model
  learns prices around every point from lat/long, using sales from *after* the ones it is tested
  on, while the comparables are restricted to sales before each one. Holding out the latest
  sales (`split test: 0.25, by: sale_day`) is how the model will be used — pricing sales after
  the ones it learned from — and there the comparables help in every case, by 1–6% MAE.
- **Same type helps a little more, not always.** It beat all types mixed in three of the four
  time splits. Here the gain is smaller than on the [synthetic data](../house-prices/)
  (−13%): the baseline already has zipcode, lat/long and a hand-made neighbourhood feature
  (`sqft_living15`), and a year of sales is a short history to compare with.
- **Real data is less tidy than synthetic data.** The 1–6% is what was left after a strong
  baseline; on data without coordinates or neighbourhood columns, or with longer history,
  expect more.

## Leakage, and how each step avoids it

- **A sale is known the day after it.** Only the date is recorded, so sales of the same day
  cannot be ordered. `set_time_index('kc_sales', 'sold_on', known_after => '1 day')` keeps them
  out of each other's features: a sale on 3 March sees sales up to 2 March.
- **One cutoff per sale, at the sale** (`kc_cutoffs`), and a sale is never its own comparable.
  An earlier sale of the same parcel is, as a buyer would know it.
- **The clustering never sees the price or the place** (`kc_listing`).
- **No transforms of the sale's own columns** (`trans_primitives := ARRAY[]::text[]`); its
  listing columns are joined back in `04_train.sql`, the price only as the target.
- **Time-ordered cross-validation**: with `by:`, pg_augur's CV folds inside the training rows
  also validate on later rows than they train on.

## Prerequisites

PostgreSQL 18 with:

- **PostGIS** (3.x)
- **pg_feature 0.5.0** or later, from this repository (`known_after` on time indexes)
- **pg_augur 0.5.0** or later from the augur repository, with clustering and `split ... by:`
  (matroidbe/augur#97)

The four steps take about 1.5 minutes together, most of it the 82 spatial features over 21,613
sales.
