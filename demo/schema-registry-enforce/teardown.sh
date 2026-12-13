#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
if [ -f proxy.pid ]; then
    kill "$(cat proxy.pid)" 2>/dev/null || true
    rm -f proxy.pid
fi
pkill -f 'DemoProxy proxy-config.yaml' 2>/dev/null || true
podman rm -f demo-kafka demo-sr >/dev/null 2>&1 || true
echo "demo containers removed, proxy stopped"
