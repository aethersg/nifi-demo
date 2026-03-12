#!/bin/sh
set -eu

# Ensure the application role password matches the runtime environment on first init.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<EOSQL
ALTER ROLE "$POSTGRES_USER" WITH LOGIN PASSWORD '$POSTGRES_PASSWORD';
EOSQL
