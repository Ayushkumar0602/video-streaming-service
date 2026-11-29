#!/usr/bin/env bash
set -euo pipefail

EC2_HOST="${1:-ubuntu@ec2-18-207-193-3.compute-1.amazonaws.com}"
KEY_PATH="${EC2_KEY:-$HOME/Downloads/test_aws_key_value.pem}"
LOCAL_PORT="${TUNNEL_PORT:-18080}"
REMOTE_PORT="${REMOTE_PORT:-8080}"

if [[ ! -f "$KEY_PATH" ]]; then
  echo "SSH key not found at: $KEY_PATH" >&2
  echo "Set EC2_KEY=/path/to/test_aws_key_value.pem and retry." >&2
  exit 1
fi

echo "Forwarding http://127.0.0.1:${LOCAL_PORT}/ -> ${EC2_HOST}:127.0.0.1:${REMOTE_PORT}"
echo "Press Ctrl+C to close tunnel."

exec ssh \
  -i "$KEY_PATH" \
  -o StrictHostKeyChecking=no \
  -o ServerAliveInterval=30 \
  -o ServerAliveCountMax=3 \
  -o ExitOnForwardFailure=yes \
  -N \
  -L "${LOCAL_PORT}:127.0.0.1:${REMOTE_PORT}" \
  "$EC2_HOST"
