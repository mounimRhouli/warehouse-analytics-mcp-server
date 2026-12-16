#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
case "${1:-}" in
  "") uv sync --locked --no-dev ;;
  --demo)
    : "${WAREHOUSE_ADMIN_URL:?Set the URL of your disposable demo database}"
    uv sync --locked --no-dev --extra pipeline
    uv run --no-sync warehouse-admin migrate
    uv run --no-sync warehouse-admin seed
    uv run --no-sync warehouse-admin refresh --full-refresh
    ;;
  *) echo "Usage: bash scripts/setup.sh [--demo]" >&2; exit 2 ;;
esac
