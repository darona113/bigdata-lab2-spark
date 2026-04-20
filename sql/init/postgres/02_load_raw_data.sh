#!/bin/bash
set -e
export PGPASSWORD="$POSTGRES_PASSWORD"
for f in /docker-entrypoint-initdb.d/data/MOCK_DATA_*.csv; do
  echo "Loading $f"
  psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "COPY mock_data FROM '$f' WITH (FORMAT csv, HEADER true);"
done
