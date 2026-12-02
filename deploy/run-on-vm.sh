#!/usr/bin/env bash
# Pulls the simulator, builds its image and (re)starts the `spottrack-simulator` container.
#
# Usage (on the VM, as a user that can run docker):
#   sudo install -m 600 /dev/null /etc/spottrack-simulator.env   # then fill it, see README
#   ./deploy/run-on-vm.sh                 # or: curl -fsSL <raw url> | bash
#
# Variables (optional): REPO_URL, BRANCH, APP_DIR, ENV_FILE, IMAGE, CONTAINER, API_PORT
set -euo pipefail

REPO_URL="${REPO_URL:-https://github.com/upc-pre-202620-1asi0657-9243-TSolutions/spottrack-iot-simulator.git}"
BRANCH="${BRANCH:-develop}"
APP_DIR="${APP_DIR:-$HOME/spottrack-iot-simulator}"
ENV_FILE="${ENV_FILE:-/etc/spottrack-simulator.env}"
IMAGE="${IMAGE:-spottrack-simulator:latest}"
CONTAINER="${CONTAINER:-spottrack-simulator}"
API_PORT="${API_PORT:-5000}"

if [[ ! -r "$ENV_FILE" ]]; then
  echo "Missing $ENV_FILE (SIMULATION_FEED_URL, SIMULATOR_API_TOKEN, MQTT_HOST, MQTT_PORT, MQTT_CA_CERT_B64...)" >&2
  exit 1
fi

if [[ -d "$APP_DIR/.git" ]]; then
  git -C "$APP_DIR" fetch --quiet origin "$BRANCH"
  git -C "$APP_DIR" checkout --quiet "$BRANCH"
  git -C "$APP_DIR" reset --quiet --hard "origin/$BRANCH"
else
  git clone --quiet --branch "$BRANCH" "$REPO_URL" "$APP_DIR"
fi
echo "Building $IMAGE from $(git -C "$APP_DIR" rev-parse --short HEAD) ($BRANCH)"
docker build --quiet -t "$IMAGE" "$APP_DIR"

docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
# the HTTP API has no authentication: only reachable from the VM itself (ssh -L 5000:127.0.0.1:5000 ...)
docker run -d \
  --name "$CONTAINER" \
  --restart=always \
  --env-file "$ENV_FILE" \
  -p "127.0.0.1:${API_PORT}:5000" \
  "$IMAGE" >/dev/null

echo "Started $CONTAINER. Logs: docker logs -f $CONTAINER"
echo "Check it:    docker exec $CONTAINER python simulator/cli.py stats"
