#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

PORT="${1:-8765}"
PASSCODE="${2:-${VOXPHONE_PASSCODE:-}}"

JAR_PATH="build/libs/voxphone-relay.jar"
if [[ -f "voxphone-relay.jar" ]]; then
    JAR_PATH="voxphone-relay.jar"
fi

if [[ ! -f "$JAR_PATH" ]]; then
    echo "[ERROR] Could not find voxphone-relay.jar!"
    echo "Run './gradlew :relay-server:build' first or place voxphone-relay.jar next to this script."
    exit 1
fi

echo "Starting VoxPhone Relay Server on local port ${PORT}..."
if [[ -n "$PASSCODE" ]]; then
    exec java -jar "$JAR_PATH" --port "$PORT" --passcode "$PASSCODE"
else
    exec java -jar "$JAR_PATH" --port "$PORT"
fi
