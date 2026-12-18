#!/bin/sh
# OmniStock: build, start and seed the whole stack. macOS (zsh) and Linux (bash).
#   ./start.sh        or   sh start.sh
# Needs only Docker and curl. Stop and delete data: docker compose down -v
set -e
cd "$(dirname "$0")"
INV=http://localhost:8082

docker info >/dev/null 2>&1 || { echo "Docker is not running: start Docker Desktop (or: sudo systemctl start docker)"; exit 1; }

echo "== Building and starting 24 containers (first build 3-5 min)"
docker compose up -d --build

echo "== Waiting for inventory-service"
i=0
until curl -sf -o /dev/null "$INV/healthz"; do
  i=$((i + 1))
  [ "$i" -gt 150 ] && { echo "inventory-service did not start in 5 min, check: docker compose ps"; exit 1; }
  sleep 2
done

echo "== Seeding products"
for f in scripts/products/*.json; do
  sku=$(basename "$f" .json)
  if curl -sf -o /dev/null "$INV/products/$sku"; then
    echo "  $sku exists"
  elif curl -sf -o /dev/null -X POST -H "Content-Type: application/json" --data-binary "@$f" "$INV/products"; then
    echo "  $sku created"
  else
    echo "  $sku FAILED"
  fi
done

echo "== Ready: http://localhost:8090"
if command -v open >/dev/null 2>&1; then open http://localhost:8090
elif command -v xdg-open >/dev/null 2>&1; then xdg-open http://localhost:8090 >/dev/null 2>&1 || true
fi
