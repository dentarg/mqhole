#!/bin/bash
# Installs the release this script is part of into /opt/mqhole and starts it.
# Runs on the host (deploy sends it over SSM). Safe to rerun.
set -euo pipefail

app=/opt/mqhole
release=$(cd "$(dirname "$0")" && pwd)

lavinmq_config() { cat "$app"/lavinmq/* 2>/dev/null | sha256sum; }

mkdir -p "$app"
before=""
[ -d "$app/lavinmq" ] && before=$(lavinmq_config)
# Sync in place: bind-mounted directories keep pointing at the same paths.
rsync -a --delete "$release"/ "$app"/
cd "$app"

docker compose up --detach --remove-orphans --wait
if [ -n "$before" ] && [ "$before" != "$(lavinmq_config)" ]; then
  docker compose restart lavinmq
fi
docker compose exec -T caddy caddy reload --config /etc/caddy/Caddyfile
docker compose ps
