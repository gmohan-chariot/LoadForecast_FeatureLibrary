#!/usr/bin/env bash
set -euo pipefail

cd /app

echo "Starting load forecasting feature pipeline job..."
echo "UTC start: $(date -u +"%Y-%m-%dT%H:%M:%SZ")"

exec "$@"
