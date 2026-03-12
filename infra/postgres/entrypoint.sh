#!/bin/sh
set -eu

apply_runtime_schema() {
  until pg_isready -h 127.0.0.1 -p 5432 -U "$POSTGRES_USER" -d "$POSTGRES_DB" >/dev/null 2>&1; do
    if ! kill -0 "$postgres_pid" 2>/dev/null; then
      wait "$postgres_pid"
      exit 1
    fi
    sleep 1
  done

  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
    -v role_name="$POSTGRES_USER" -v role_password="$POSTGRES_PASSWORD" <<'EOSQL'
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'role_name', :'role_password') \gexec
EOSQL

  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -f /docker-entrypoint-initdb.d/01-weather-schema.sql
}

docker-entrypoint.sh "$@" &
postgres_pid=$!

forward_signal() {
  kill -TERM "$postgres_pid" 2>/dev/null || true
  wait "$postgres_pid"
}

trap forward_signal INT TERM

apply_runtime_schema

wait "$postgres_pid"
