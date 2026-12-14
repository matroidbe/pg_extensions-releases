#!/usr/bin/env bash
# Run the house-prices example against a database that has PostGIS, pg_feature
# and pg_augur installed (see README.md). Connection settings come from the
# usual PG* environment variables, e.g.
#   PGHOST=localhost PGPORT=5432 PGDATABASE=houses ./run.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
for step in 01_houses 02_house_types 03_features 04_train; do
    echo "==> $step"
    psql -X -v ON_ERROR_STOP=1 -f "$step.sql"
done
