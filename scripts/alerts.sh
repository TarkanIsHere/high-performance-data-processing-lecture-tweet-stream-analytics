#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose logs --tail 100 -f flink-taskmanager | grep --line-buffered -A 2 'ALERT #'
