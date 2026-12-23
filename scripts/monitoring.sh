#!/bin/bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
case "${1:-}" in
    start) exec docker compose -p omniguardy-monitoring -f "$root/docker-compose.yml" up -d ;;
    stop) exec docker compose -p omniguardy-monitoring -f "$root/docker-compose.yml" stop ;;
    status) exec docker compose -p omniguardy-monitoring -f "$root/docker-compose.yml" ps ;;
    *) echo "Usage: $0 start|stop|status" >&2; exit 2 ;;
esac
