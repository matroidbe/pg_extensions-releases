#!/usr/bin/env bash
# Run the King County example against a database that has PostGIS, pg_feature
# and pg_augur installed (see README.md). Connection settings come from the
# usual PG* environment variables, e.g.
#   PGHOST=localhost PGPORT=5432 PGDATABASE=kc ./run.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

# King County house sales, May 2014 - May 2015: OpenML dataset 42092 (CC0)
if [[ ! -f data/house_sales.csv ]]; then
    mkdir -p data
    curl -fsSL https://openml.org/data/v1/download/21578898/house_sales.arff -o data/house_sales.arff
    sed '1,/^@DATA/d; /^[[:space:]]*$/d' data/house_sales.arff > data/house_sales.csv
fi

for step in 01_sales 02_house_types 03_features 04_train; do
    echo "==> $step"
    psql -X -v ON_ERROR_STOP=1 -f "$step.sql"
done
