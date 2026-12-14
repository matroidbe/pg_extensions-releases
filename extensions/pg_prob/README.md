# pg_prob - Probabilistic Data Types

Probabilistic data types for Monte Carlo simulation in PostgreSQL. The `dist` type represents uncertain values that propagate uncertainty through arithmetic operations.

## One quantity, one draw

Every place a distribution is written is drawn on its own. When the same
quantity appears twice in a model, wrap it in `shared(id, dist)`, or each use
is a different draw and the spread comes out wrong:

```sql
SET search_path TO pgprob, public;

-- profit = units * price - units * cost, a thin margin on uncertain volume
-- units written twice: two independent draws per run
SELECT stddev(normal(1000, 200) * normal(10.5, 0.1) - normal(1000, 200) * normal(10, 0.1));
-- ≈ 2900 (wrong)

-- one draw per run, wherever it appears
WITH m AS (SELECT shared('units', normal(1000, 200)) AS units)
SELECT stddev(units * normal(10.5, 0.1) - units * normal(10, 0.1)) FROM m;
-- ≈ 180
```

`inputs(dist)` lists what a model is made of. `draws > 1` marks an input
written more than once without `shared`: fine for distinct things with the same
parameters (two identical machines), wrong for one quantity used twice.

```sql
SELECT kind, params, shared_id, uses, draws
FROM inputs(normal(1000, 200) * normal(10.5, 0.1) - normal(1000, 200) * normal(10, 0.1));
--   kind  |             params             | shared_id | uses | draws
-- --------+--------------------------------+-----------+------+-------
--  normal | {"mu": 1000.0, "sigma": 200.0} |           |    2 |     2   <- written twice
--  normal | {"mu": 10.0, "sigma": 0.1}     |           |    1 |     1
--  normal | {"mu": 10.5, "sigma": 0.1}     |           |    1 |     1
```

Inputs that are different but move together: `correlate` (see Correlated Inputs).

## Schema

`pgprob`. The operators (`+`, `-`, `*`, `/` on `dist`) live there too, so put
it on the search path to use them: `SET search_path TO pgprob, public`. The
examples below that use operators assume it.

## Custom Types

- `dist` - Distribution type supporting literals, parametric distributions, and computed distributions.
- `DistAvgState` - Former aggregate state for AVG(dist); unused since 0.4.0.
- `FitState` - Internal aggregate state for distribution fitting.

## SQL API

### Distribution Constructors

#### literal

Create a literal (certain) distribution from a numeric value.

```sql
SELECT pgprob.literal(42.0);
SELECT 42.0::dist;  -- Implicit cast
```

**Parameters:**
- `value FLOAT8|FLOAT4|INTEGER|NUMERIC` - The certain value

**Returns:** `dist`

#### normal

Create a normal (Gaussian) distribution N(mu, sigma).

```sql
SELECT pgprob.normal(100, 15);  -- IQ distribution
```

**Parameters:**
- `mu FLOAT8` - Mean
- `sigma FLOAT8` - Standard deviation (must be >= 0)

**Returns:** `dist`

#### uniform

Create a uniform distribution U(min, max).

```sql
SELECT pgprob.uniform(0, 100);  -- Random 0-100
```

**Parameters:**
- `min FLOAT8` - Minimum value
- `max FLOAT8` - Maximum value (must be >= min)

**Returns:** `dist`

#### triangular

Create a triangular distribution Tri(min, mode, max).

```sql
SELECT pgprob.triangular(10, 20, 40);  -- Most likely 20
```

**Parameters:**
- `min FLOAT8` - Minimum value
- `mode FLOAT8` - Most likely value
- `max FLOAT8` - Maximum value

**Returns:** `dist`

#### beta

Create a beta distribution scaled to [min, max].

```sql
SELECT pgprob.beta(2, 5, 0, 100);  -- Skewed right
```

**Parameters:**
- `alpha FLOAT8` - Alpha parameter (must be > 0)
- `beta_param FLOAT8` - Beta parameter (must be > 0)
- `min FLOAT8 DEFAULT 0.0` - Scale minimum
- `max FLOAT8 DEFAULT 1.0` - Scale maximum

**Returns:** `dist`

#### lognormal

Create a log-normal distribution LogN(mu, sigma).

```sql
SELECT pgprob.lognormal(0, 0.5);
```

**Parameters:**
- `mu FLOAT8` - Mean of underlying normal
- `sigma FLOAT8` - Std dev of underlying normal (must be >= 0)

**Returns:** `dist`

#### pert

Create a PERT distribution (modified beta) for project estimation.

```sql
SELECT pgprob.pert(5, 10, 20);  -- Task duration estimate
```

**Parameters:**
- `min FLOAT8` - Optimistic estimate
- `mode FLOAT8` - Most likely estimate
- `max FLOAT8` - Pessimistic estimate
- `lambda FLOAT8 DEFAULT 4.0` - Mode weight

**Returns:** `dist`

#### poisson

Create a Poisson distribution Pois(lambda) for count data.

```sql
SELECT pgprob.poisson(5);  -- Events per hour
```

**Parameters:**
- `lambda FLOAT8` - Rate parameter (must be > 0)

**Returns:** `dist`

#### exponential

Create an exponential distribution Exp(lambda) for waiting times.

```sql
SELECT pgprob.exponential(0.1);  -- Time between events
```

**Parameters:**
- `lambda FLOAT8` - Rate parameter (must be > 0)

**Returns:** `dist`

### Conditional Constructors

#### if_above

Create a conditional distribution: if test > threshold, use then_dist, else use else_dist.

```sql
SELECT pgprob.if_above(
    pgprob.normal(100, 20), 90,          -- test: revenue > 90?
    pgprob.normal(100, 20) * 0.05,       -- then: 5% bonus
    pgprob.literal(0)                    -- else: no bonus
);
```

**Parameters:**
- `test_dist dist` - Distribution to test
- `threshold FLOAT8` - Threshold value
- `then_dist dist` - Result when test > threshold
- `else_dist dist` - Result when test <= threshold

**Returns:** `dist`

#### if_below

Create a conditional distribution: if test < threshold, use then_dist, else use else_dist.

```sql
SELECT pgprob.if_below(
    pgprob.normal(100, 20), 50,          -- test: revenue < 50?
    pgprob.literal(0),                   -- then: churned
    pgprob.normal(100, 20)               -- else: retained
);
```

**Parameters:**
- `test_dist dist` - Distribution to test
- `threshold FLOAT8` - Threshold value
- `then_dist dist` - Result when test < threshold
- `else_dist dist` - Result when test >= threshold

**Returns:** `dist`

#### if_then

Create a probability-based conditional: with probability p, use then_dist, else use else_dist.

```sql
SELECT pgprob.if_then(
    0.3,                                 -- 30% chance
    pgprob.literal(0),                   -- of churning
    pgprob.normal(100, 20)               -- else: retained
);
```

**Parameters:**
- `probability FLOAT8` - Probability of then branch (0-1)
- `then_dist dist` - Result with given probability
- `else_dist dist` - Result with complementary probability

**Returns:** `dist`

### Sampling

#### sample

Sample a single value from a distribution.

```sql
SELECT pgprob.sample(pgprob.normal(100, 15));
-- Returns: 97.32 (random)
```

**Parameters:**
- `dist dist` - Distribution to sample
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### samples

Sample multiple values from a distribution.

```sql
SELECT pgprob.samples(pgprob.normal(0, 1), 1000);
-- Returns: ARRAY of 1000 samples
```

**Parameters:**
- `dist dist` - Distribution to sample
- `n INTEGER` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8[]`

### Summary Statistics

#### summarize

Compute summary statistics via Monte Carlo simulation.

```sql
SELECT pgprob.summarize(price * quantity, 10000);
-- {"mean": 1234, "std": 56, "p5": 1100, "p50": 1230, "p95": 1340, ...}
```

**Parameters:**
- `dist dist` - Distribution to summarize
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `JSONB` - Statistics including mean, std, min, max, p5, p10, p25, p50, p75, p90, p95, `n` (runs) and `nan` (undefined runs)

A run is undefined (NaN) after `x / 0`, `dist_sqrt` of a negative or `dist_ln`
of a non-positive value. Every statistic (`summarize`, `mean`, `percentile`,
`variance`, `stddev`, `prob_*`, `covariance`, `correlation`) leaves those runs
out; `summarize` reports how many there were.

#### mean

Get the mean of a distribution via sampling.

```sql
SELECT pgprob.mean(pgprob.normal(100, 15));
-- Returns: ~100
```

**Parameters:**
- `dist dist` - Distribution
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### variance

Get the variance of a distribution via sampling.

```sql
SELECT pgprob.variance(pgprob.normal(0, 10), 50000);
-- Returns: ~100
```

**Parameters:**
- `dist dist` - Distribution
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### stddev

Get the standard deviation of a distribution via sampling.

```sql
SELECT pgprob.stddev(pgprob.normal(0, 10), 50000);
-- Returns: ~10
```

**Parameters:**
- `dist dist` - Distribution
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### covariance

Get the covariance between two distributions. Both are drawn in the same runs,
so a `shared` input or a `correlate` group they have in common is one draw per
run, and the covariance shows the dependence the model contains. Unrelated
inputs give about 0.

```sql
WITH v AS (SELECT pgprob.shared('x', pgprob.normal(0, 10)) AS x)
SELECT pgprob.covariance(x, x + pgprob.normal(0, 5), 50000) FROM v;  -- ≈ 100 = var(x)
```

**Parameters:**
- `dist1 dist` - First distribution
- `dist2 dist` - Second distribution
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### correlation

Get the Pearson correlation between two distributions, drawn in the same runs
(see `covariance`). 0 when either is constant.

```sql
WITH g AS (SELECT pgprob.correlate('demand',
             ARRAY[pgprob.normal(100, 10), pgprob.normal(50, 5)],
             ARRAY[[1, 0.8], [0.8, 1]]::float8[]) AS c)
SELECT pgprob.correlation(c[1], c[2], 50000) FROM g;   -- ≈ 0.8
```

**Parameters:**
- `dist1 dist` - First distribution
- `dist2 dist` - Second distribution
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### percentile

Get a specific percentile of a distribution.

```sql
SELECT pgprob.percentile(pgprob.normal(100, 15), 0.95);
-- Returns: ~124.7 (95th percentile)
```

**Parameters:**
- `dist dist` - Distribution
- `p FLOAT8` - Percentile (0-1)
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

### Probability Queries

#### prob_below

Probability that distribution is below a threshold.

```sql
SELECT pgprob.prob_below(pgprob.normal(100, 15), 85);
-- Returns: ~0.159 (15.9% chance below 85)
```

**Parameters:**
- `dist dist` - Distribution
- `threshold FLOAT8` - Threshold value
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### prob_above

Probability that distribution is above a threshold.

```sql
SELECT pgprob.prob_above(pgprob.normal(100, 15), 115);
-- Returns: ~0.159
```

**Parameters:**
- `dist dist` - Distribution
- `threshold FLOAT8` - Threshold value
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

#### prob_between

Probability that distribution is between two thresholds.

```sql
SELECT pgprob.prob_between(pgprob.normal(100, 15), 85, 115);
-- Returns: ~0.683 (68.3% within 1 std dev)
```

**Parameters:**
- `dist dist` - Distribution
- `lower FLOAT8` - Lower bound
- `upper FLOAT8` - Upper bound
- `n INTEGER DEFAULT 10000` - Number of samples
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `FLOAT8`

### NULL Handling

#### coalesce

Return the first non-NULL distribution. Overloaded for 2, 3, or 4 arguments.

```sql
SELECT pgprob.coalesce(NULL::dist, pgprob.normal(100, 10));
SELECT pgprob.coalesce(NULL::dist, NULL::dist, pgprob.literal(42));
SELECT pgprob.coalesce(a, b, c, pgprob.literal(0));  -- 4-arg form
```

**Parameters:**
- `a, b, [c, [d]] dist` - Distributions to check (2-4 arguments)

**Returns:** `dist` (nullable)

#### nvl

Return the distribution if non-NULL, otherwise the default.

```sql
SELECT pgprob.nvl(nullable_forecast, pgprob.normal(20000, 10000));
```

**Parameters:**
- `dist dist` - Distribution to check (nullable)
- `default dist` - Default distribution if first is NULL

**Returns:** `dist`

### Correlated Inputs

#### correlate

Make inputs move together, and keep doing so through arithmetic. Returns one
`dist` per input; each keeps its own distribution, and every expression built
from them (totals, ratios, `prob_above`, …) carries the correlation.

```sql
WITH g AS (
  SELECT pgprob.correlate('demand',
           ARRAY[pgprob.normal(100, 10), pgprob.normal(200, 20)],
           ARRAY[[1, 0.8], [0.8, 1]]::float8[]) AS c
)
SELECT pgprob.stddev(c[1] + c[2]) FROM g;
-- ≈ 28.6 = sqrt(10² + 20² + 2·0.8·10·20); independent inputs would give 22.4
```

**Parameters:**
- `id TEXT` - Names the group. Elements of one group are drawn together in each run
- `dists dist[]` - Parametric distributions (`literal`, `normal`, `uniform`,
  `triangular`, `beta`, `lognormal`, `pert`, `poisson`, `exponential`); not expressions
- `correlations FLOAT8[]` - k×k correlation matrix, 2-D or flat row-major: symmetric,
  1 on the diagonal, positive definite (use `shared` for a correlation of 1)

**Returns:** `dist[]`

The matrix is the correlation of the underlying normals (a Gaussian copula),
as in `correlated_sample` and `simulate`. For normal inputs it is the
correlation of the values; for others the rank correlation is a little lower
(at most 0.018). An element used twice is one draw per run, like `shared`.
Each element stores the whole matrix, so keep groups to tens of inputs.

#### joint_samples

Runs of several distributions drawn together, one row per run: export
consistent scenarios. Shared inputs and correlated groups are drawn once per run.

```sql
WITH g AS (SELECT pgprob.correlate('demand',
             ARRAY[pgprob.normal(100, 10), pgprob.normal(200, 20)],
             ARRAY[1, 0.8, 0.8, 1]) AS c)
SELECT sample_idx, values[1] AS north, values[2] AS south, values[1] + values[2] AS total
FROM g, pgprob.joint_samples(ARRAY[c[1], c[2]], 1000, 42);
```

**Parameters:**
- `dists dist[]` - Distributions to draw together
- `n INTEGER DEFAULT 1000` - Number of runs
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `TABLE (sample_idx INTEGER, values FLOAT8[])`

### Correlated Sampling

`correlated_pair` and `correlated_sample` return correlated numbers, not
distributions: use `correlate` to compute with correlated inputs.

#### correlated_pair

Generate correlated sample pairs from two distributions using a Gaussian copula.

```sql
SELECT val1, val2
FROM pgprob.correlated_pair(
    pgprob.normal(100, 10),   -- distribution 1
    pgprob.normal(50, 5),     -- distribution 2
    0.8,                      -- correlation coefficient (-1 to 1)
    5000,                     -- number of samples
    42                        -- seed
);
```

**Parameters:**
- `dist1 dist` - First distribution
- `dist2 dist` - Second distribution
- `rho FLOAT8` - Correlation coefficient (-1 to 1)
- `n INTEGER DEFAULT 1000` - Number of sample pairs
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `TABLE (val1 FLOAT8, val2 FLOAT8)`

#### correlated_sample

Generate correlated sample vectors from multiple distributions using a Gaussian copula.

```sql
SELECT sample_idx, values
FROM pgprob.correlated_sample(
    ARRAY[pgprob.normal(100, 10), pgprob.normal(50, 5)],
    ARRAY[1.0, 0.8, 0.8, 1.0],   -- flat 2x2 correlation matrix (row-major)
    5000, 42
);
```

**Parameters:**
- `dists dist[]` - Array of distributions
- `correlations FLOAT8[]` - Flat NxN correlation matrix (row-major)
- `n INTEGER DEFAULT 1000` - Number of sample vectors
- `seed BIGINT DEFAULT NULL` - Optional random seed

**Returns:** `TABLE (sample_idx INTEGER, values FLOAT8[])`

## Operators

Distributions support arithmetic operations that propagate uncertainty:

| Operator | Syntax | Description |
|----------|--------|-------------|
| `+` | `dist + dist` or `dist + numeric` | Addition |
| `-` | `dist - dist` or `dist - numeric` | Subtraction |
| `*` | `dist * dist` or `dist * numeric` | Multiplication |
| `/` | `dist / dist` or `dist / numeric` | Division |
| `-` (unary) | `-dist` | Negation |

### Mathematical Functions

| Function | Description |
|----------|-------------|
| `pgprob.dist_abs(dist)` | Absolute value |
| `pgprob.dist_sqrt(dist)` | Square root |
| `pgprob.dist_exp(dist)` | Exponential (e^x) |
| `pgprob.dist_ln(dist)` | Natural logarithm |

### Implicit Casts

Numeric types cast automatically to `dist`:

| From | Example |
|------|---------|
| `float8` | `pgprob.normal(0,1) + 42.0` |
| `float4` | `pgprob.normal(0,1) + 42.0::float4` |
| `integer` | `pgprob.normal(0,1) + 42` |
| `numeric` | `pgprob.normal(0,1) + 42.00::numeric` |
| `text` | `'{"t":"normal","p":{"Normal":{"mu":0,"sigma":1}}}'::pgprob.dist` |

## Shared inputs

Every place a distribution appears in an expression is drawn on its own:
`d - d` is not 0, because `d` is copied into the expression twice. Wrap an input
in `shared(id, dist)` to draw it once per run, wherever it appears:

```sql
WITH x AS (SELECT pgprob.shared('deal-17/amount', pgprob.normal(100, 15)) AS d)
SELECT pgprob.stddev(pgprob.dist_sub(d, d), 1000) FROM x;   -- 0
```

The id names the input: nodes with the same id must hold the same distribution,
and different ids are drawn independently. A spreadsheet uses one id per cell.
An id that appears once costs nothing extra.

### inputs

The distinct uncertain inputs of a distribution, without sampling.

**Parameters:**
- `dist dist` - The model to inspect

**Returns:** `TABLE (kind TEXT, params JSONB, shared_id TEXT, correlated TEXT, uses INTEGER, draws INTEGER)`

- `kind`, `params` - Constructor and its parameters (literals are not listed)
- `shared_id` - Id of the nearest enclosing `shared`
- `correlated` - `group[i]` for an element of a `correlate` group
- `uses` - Places of the model that hold this input
- `draws` - Independent draws per run: `uses`, or 1 when shared or correlated

Rows with the most draws come first.

## Aggregates

| Aggregate | Description |
|-----------|-------------|
| `pgprob.sum(dist)` | Sum distributions across rows |
| `pgprob.avg(dist)` | Average distribution across rows (sum / count) |
| `pgprob.min(dist)` | Element-wise minimum across rows |
| `pgprob.max(dist)` | Element-wise maximum across rows |

All aggregates skip NULL values and return a `dist` that can be sampled or summarized.
The result is one node over all rows, so it can be stored and read back however
many rows there are (before 0.4.0, about 50 rows was the limit).

```sql
SELECT pgprob.mean(pgprob.sum(cost_estimate), 10000) FROM project_tasks;
SELECT pgprob.summarize(pgprob.avg(revenue_forecast)) FROM clients;
```

## Distribution Fitting Aggregates

Fit parametric distributions from column data.

| Aggregate | Description |
|-----------|-------------|
| `pgprob.fit_normal(float8)` | Fit normal(mean, std) from data |
| `pgprob.fit_uniform(float8)` | Fit uniform(min, max) from data |
| `pgprob.fit_lognormal(float8)` | Fit lognormal(mu, sigma) from log-space stats |

```sql
-- Fit a normal distribution from historical revenue
SELECT pgprob.fit_normal(revenue) FROM client_revenue WHERE client_id = 'c01';

-- Fit per client
SELECT client_id, pgprob.fit_normal(revenue) AS rev_dist
FROM client_revenue
GROUP BY client_id;
```

## Example

```sql
SET search_path TO pgprob, public;

-- Monte Carlo project estimation
CREATE TABLE tasks (
    name TEXT,
    duration_estimate dist  -- PERT distribution
);

INSERT INTO tasks VALUES
    ('Design', pgprob.pert(5, 10, 20)),
    ('Build', pgprob.pert(10, 15, 30)),
    ('Test', pgprob.pert(3, 5, 10));

-- Total project duration with uncertainty
SELECT pgprob.summarize(pgprob.sum(duration_estimate)) FROM tasks;
-- {"mean": 33, "p50": 33, "p95": 41, "nan": 0, ...}

-- Probability of finishing in 40 days
SELECT pgprob.prob_below(pgprob.sum(duration_estimate), 40) FROM tasks;
-- 0.92 (92% chance)

-- Financial model with conditionals: the bonus is 5% of the same revenue the
-- test sees, so revenue is shared
WITH m AS (SELECT pgprob.shared('revenue', pgprob.normal(100000, 20000)) AS revenue)
SELECT pgprob.mean(
    pgprob.if_above(
        revenue, 80000,
        revenue * 0.05,                   -- bonus if above target
        pgprob.literal(0)
    ),
    10000
) AS expected_bonus
FROM m;
-- ≈ 4460

-- Correlated risk analysis: two markets that move together
WITH g AS (SELECT pgprob.correlate('markets',
             ARRAY[pgprob.normal(100, 10), pgprob.normal(50, 5)],
             ARRAY[1, 0.8, 0.8, 1]) AS c)
SELECT pgprob.prob_below(c[1] + c[2], 130) AS p_total_below_130,
       pgprob.correlation(c[1], c[2])     AS correlation
FROM g;
-- 0.08 | 0.80
```
