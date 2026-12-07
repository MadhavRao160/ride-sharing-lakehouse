#!/usr/bin/env bash
# Stop the Lab 24 DR cluster (dr1 + mm2) and delete its data.
# Run this BEFORE ./local/down.sh (DR uses the primary's Docker network).
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
NET=$(docker inspect kafka1 -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' 2>/dev/null || echo local_default)
PRIMARY_NET=$NET docker compose -p rs-dr -f "$HERE/docker-compose.yml" down -v
echo "DR cluster stopped and data deleted"
