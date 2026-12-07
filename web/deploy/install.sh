#!/bin/bash
# Installs the release this script is part of into /opt/mqhole and starts it.
# Runs on the host (deploy sends it over SSM). Safe to rerun.
set -euo pipefail

app=/opt/mqhole
release=$(cd "$(dirname "$0")" && pwd)

# Compose builds LavinMQ from source, which needs BuildKit and more memory
# than a small instance has.
docker buildx version >/dev/null 2>&1 || DEBIAN_FRONTEND=noninteractive apt-get install -y docker-buildx
if [ -z "$(swapon --show --noheadings)" ]; then
  [ -f /swapfile ] || { fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap /swapfile; }
  swapon /swapfile
  grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >>/etc/fstab
fi

lavinmq_config() { cat "$app"/lavinmq/* 2>/dev/null | sha256sum; }

mkdir -p "$app"
before=""
[ -d "$app/lavinmq" ] && before=$(lavinmq_config)
# Sync in place: bind-mounted directories keep pointing at the same paths.
rsync -a --delete "$release"/ "$app"/
cd "$app"

# Build a new LavinMQ before touching the running one
image=$(docker compose config --images lavinmq)
docker image inspect "$image" >/dev/null 2>&1 || docker compose build lavinmq

# LavinMQ loads definitions only into objects that don't exist yet, so a
# changed config gets a broker with empty data. Queued transfers are dropped;
# they expire within the hour anyway.
if [ -n "$before" ] && [ "$before" != "$(lavinmq_config)" ]; then
  docker compose rm --stop --force lavinmq
  docker volume rm --force mqhole_lavinmq-data
fi
docker compose up --detach --remove-orphans --wait
docker compose exec -T caddy caddy reload --config /etc/caddy/Caddyfile
docker compose ps
