#!/usr/bin/env bash
# Route ClickHouse traffic through Cloudflare tunnel TCP routes instead of the public internet.
#
# Starts two `cloudflared access tcp` forwarders on 127.0.0.1, one per ClickHouse port
# (8443 = HTTPS interface used by dlt/clickhouse-connect loads, 9440 = native TLS used by
# the dlt sql client), each authenticated with a Cloudflare Access service token. Then it
# points the ClickHouse hostname at 127.0.0.1 in /etc/hosts. dlt keeps connecting to the
# same name and ports, so the server certificate still matches and nothing in
# .dlt/secrets.toml changes.
#
# Inputs, from secrets (see the "ClickHouse tunnel" note in CLAUDE.md):
#   CLICK_HOST                  ClickHouse hostname used in the dlt credentials
#   CLICK_ROUTE_HTTP            tunnel route hostname that forwards to port 8443
#   CLICK_ROUTE_NATIVE          tunnel route hostname that forwards to port 9440
#   CLICK_ACCESS_CLIENT_ID      Access service token client id
#   CLICK_ACCESS_CLIENT_SECRET  Access service token client secret
# Unless all five are set this does nothing and ClickHouse is reached directly, as before.
#
# The forwarders keep running after this step; the runner reaps them at job end.
set -euo pipefail

CLOUDFLARED_VERSION=2026.12.0
# sha256 of cloudflared-linux-amd64 from that release (also listed in its release notes).
CLOUDFLARED_SHA256=55a73f40dfac9bee4a3bde83d8e8ff9364ba35816c4921adca949dc4fb9ba3ef
HTTP_PORT=8443
NATIVE_PORT=9440
READY_TIMEOUT_SECONDS=90

names=(CLICK_HOST CLICK_ROUTE_HTTP CLICK_ROUTE_NATIVE CLICK_ACCESS_CLIENT_ID CLICK_ACCESS_CLIENT_SECRET)
missing=()
for name in "${names[@]}"; do
  if [ -n "${!name:-}" ]; then
    echo "::add-mask::${!name}"
  else
    missing+=("$name")
  fi
done
if [ "${#missing[@]}" -eq "${#names[@]}" ]; then
  echo "ClickHouse tunnel secrets are not set; connecting to ClickHouse directly."
  exit 0
fi
if [ "${#missing[@]}" -gt 0 ]; then
  # Skip rather than fail, so adding the secrets one by one cannot break scheduled runs.
  echo "::warning::ClickHouse tunnel skipped, missing secrets: ${missing[*]}"
  exit 0
fi

if [ "$(uname -m)" != x86_64 ]; then
  echo "::error::clickhouse-tunnel.sh only installs the linux amd64 cloudflared, got $(uname -m)"
  exit 1
fi

dir="$RUNNER_TEMP/clickhouse-tunnel"
mkdir -p "$dir"
cloudflared="$dir/cloudflared"
curl -fsSL --retry 3 --retry-delay 2 --retry-all-errors --connect-timeout 10 --max-time 120 \
  -o "$cloudflared" \
  "https://github.com/cloudflare/cloudflared/releases/download/$CLOUDFLARED_VERSION/cloudflared-linux-amd64"
echo "$CLOUDFLARED_SHA256  $cloudflared" | sha256sum -c -
chmod +x "$cloudflared"
"$cloudflared" --version

# cloudflared reads the service token from these; they stay local to this script.
export TUNNEL_SERVICE_TOKEN_ID="$CLICK_ACCESS_CLIENT_ID"
export TUNNEL_SERVICE_TOKEN_SECRET="$CLICK_ACCESS_CLIENT_SECRET"

pids=()
start_forwarder() {  # <route hostname> <local port>
  # Own log file and no inherited stdio: the step's output file is removed when it ends.
  nohup "$cloudflared" access tcp --hostname "$1" --url "127.0.0.1:$2" \
    </dev/null >"$dir/cloudflared-$2.log" 2>&1 &
  pids+=("$!")
}
start_forwarder "$CLICK_ROUTE_HTTP" "$HTTP_PORT"
start_forwarder "$CLICK_ROUTE_NATIVE" "$NATIVE_PORT"

echo "127.0.0.1 $CLICK_HOST" | sudo tee -a /etc/hosts >/dev/null

fail() {
  echo "::error::$1"
  for port in "$HTTP_PORT" "$NATIVE_PORT"; do
    echo "--- cloudflared $port log (tail)"
    tail -n 40 "$dir/cloudflared-$port.log" || true
  done
  echo "--- last probe output"
  cat "$dir/probe.log" || true
  exit 1
}

# An open local port only proves the listener is up: cloudflared dials Cloudflare per
# connection, so a bad token or route shows up only on a real request. Probe both ports
# end to end, by hostname, with certificate verification, like the clients do.
probe_http() {
  curl -fsS --max-time 15 -o /dev/null "https://$CLICK_HOST:$HTTP_PORT/ping"
}
probe_native() {
  python3 -I - "$CLICK_HOST" "$NATIVE_PORT" <<'PY'
import socket, ssl, sys
host, port = sys.argv[1], int(sys.argv[2])
ctx = ssl.create_default_context()
with socket.create_connection((host, port), timeout=15) as sock:
    with ctx.wrap_socket(sock, server_hostname=host):
        pass
PY
}

deadline=$((SECONDS + READY_TIMEOUT_SECONDS))
until { probe_http && probe_native; } >"$dir/probe.log" 2>&1; do
  for pid in "${pids[@]}"; do
    kill -0 "$pid" 2>/dev/null || fail "a cloudflared forwarder exited"
  done
  [ "$SECONDS" -lt "$deadline" ] || fail "ClickHouse not reachable through the tunnel after ${READY_TIMEOUT_SECONDS}s"
  sleep 3
done
echo "ClickHouse reachable through the Cloudflare tunnel on ports $HTTP_PORT and $NATIVE_PORT."
