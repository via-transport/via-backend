#!/usr/bin/env bash
# Run the Via gateway locally against PostgreSQL with auth disabled.
# Intended for admin-app PoC testing (routes, services, schedules).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CONTAINER_NAME="${VIA_POSTGRES_CONTAINER_NAME:-via-postgres}"
DB_NAME="${VIA_POSTGRES_DB:-via}"
DB_USER="${VIA_POSTGRES_USER:-via}"
DB_PASS="${VIA_POSTGRES_PASSWORD:-via}"
DB_PORT="${VIA_POSTGRES_PORT:-5432}"
DEMO_FLEET_ID="${VIA_FLEET_ID:-school-west}"

# Use an explicitly provided DATABASE_URL, or build one from the container settings.
if [ -n "${DATABASE_URL:-}" ]; then
  echo "Using provided DATABASE_URL"
else
  DATABASE_URL="postgres://${DB_USER}:${DB_PASS}@localhost:${DB_PORT}/${DB_NAME}"
  # Check if the Postgres container is already running.
  if ! docker ps --format '{{.Names}}' | grep -qx "$CONTAINER_NAME"; then
    echo "Starting Postgres container: $CONTAINER_NAME"
    docker run -d \
      --name "$CONTAINER_NAME" \
      -e POSTGRES_USER="$DB_USER" \
      -e POSTGRES_PASSWORD="$DB_PASS" \
      -e POSTGRES_DB="$DB_NAME" \
      -p "${DB_PORT}:5432" \
      --rm \
      postgres:16-alpine \
      > /dev/null

    echo "Waiting for Postgres to be ready..."
    for _ in {1..30}; do
      if docker exec "$CONTAINER_NAME" pg_isready -U "$DB_USER" -d "$DB_NAME" > /dev/null 2>&1; then
        break
      fi
      sleep 1
    done
  else
    echo "Postgres container already running: $CONTAINER_NAME"
  fi
fi

export PG_HOST="localhost"
export PG_PORT="$DB_PORT"
export PG_USER="$DB_USER"
export PG_PASSWORD="$DB_PASS"
export PG_DATABASE="$DB_NAME"
export LISTEN_ADDR=":9090"
export AUTH_ENABLED="false"
export STORE_BACKEND="postgres"
export SEED_DEMO_FLEET="true"
export VIA_FLEET_ID="$DEMO_FLEET_ID"
export LOG_LEVEL="info"

cd "$PROJECT_ROOT"
echo "Starting Via gateway on $LISTEN_ADDR (fleet=$DEMO_FLEET_ID, auth=disabled)"
echo "Postgres: postgres://$PG_USER:$PG_PASSWORD@$PG_HOST:$PG_PORT/$PG_DATABASE"
go run ./cmd/gateway
