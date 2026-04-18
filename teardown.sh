#!/usr/bin/env bash
# Nexus Analytics – Teardown
set -euo pipefail

echo "Stopping Nexus Analytics …"
docker compose down --remove-orphans

read -p "Remove all data volumes? [y/N] " confirm
if [[ "$confirm" =~ ^[Yy]$ ]]; then
  docker compose down -v
  echo "Volumes removed."
fi

echo "Done."
