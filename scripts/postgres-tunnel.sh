#!/usr/bin/env bash
# Route the travel Postgres through a Cloudflare tunnel TCP route instead of the public internet.
#
# Starts a `cloudflared access tcp` forwarder on 127.0.0.1, authenticated with the same Access
# service token as the ClickHouse routes, checks that a Postgres server answers through it, and
# then sets PG_REPLICATION_TUNNEL for the next steps. pipelines/pg/db_utils.py connects there
# instead of to the host and port in the dlt credentials; the login itself is unchanged.
#
# Runs after scripts/clickhouse-tunnel.sh and uses the pinned cloudflared that step installed.
#
# Inputs, from secrets (see the "Postgres tunnel" note in CLAUDE.md):
#   PG_ROUTE                    tunnel route hostname that forwards to Postgres
#   CLICK_ACCESS_CLIENT_ID      Access service token client id
#   CLICK_ACCESS_CLIENT_SECRET  Access service token client secret
# Without PG_ROUTE this does nothing and Postgres is reached directly, as before.
#
# The forwarder keeps running after this step; the runner reaps it at job end.
set -euo pipefail

LOCAL_PORT=15432
READY_TIMEOUT_SECONDS=${READY_TIMEOUT_SECONDS:-90}

if [ -z "${PG_ROUTE:-}" ]; then
  echo "PG_ROUTE is not set; connecting to Postgres directly."
  exit 0
fi
echo "::add-mask::$PG_ROUTE"

# PG_ROUTE is the opt-in, so from here on a problem fails the job instead of going direct.
for name in CLICK_ACCESS_CLIENT_ID CLICK_ACCESS_CLIENT_SECRET; do
  if [ -z "${!name:-}" ]; then
    echo "::error::PG_ROUTE is set but $name is not"
    exit 1
  fi
  echo "::add-mask::${!name}"
done
cloudflared="$RUNNER_TEMP/clickhouse-tunnel/cloudflared"
if [ ! -x "$cloudflared" ]; then
  echo "::error::cloudflared is missing: run scripts/clickhouse-tunnel.sh first, with its CLICK_* secrets set"
  exit 1
fi

dir="$RUNNER_TEMP/postgres-tunnel"
mkdir -p "$dir"

# cloudflared reads the service token from these; they stay local to this script.
export TUNNEL_SERVICE_TOKEN_ID="$CLICK_ACCESS_CLIENT_ID"
export TUNNEL_SERVICE_TOKEN_SECRET="$CLICK_ACCESS_CLIENT_SECRET"

# Own log file and no inherited stdio: the step's output file is removed when it ends.
nohup "$cloudflared" access tcp --hostname "$PG_ROUTE" --url "127.0.0.1:$LOCAL_PORT" \
  </dev/null >"$dir/cloudflared.log" 2>&1 &
pid=$!

fail() {
  echo "::error::$1"
  echo "--- cloudflared log (tail)"
  tail -n 40 "$dir/cloudflared.log" || true
  echo "--- last probe output"
  cat "$dir/probe.log" || true
  kill "$pid" 2>/dev/null || true
  exit 1
}

# An open local port only proves the forwarder is up. Send Postgres's SSLRequest, which needs no
# login: a server answers with one byte, S (TLS offered) or N (not offered).
probe() {
  python3 -I - "$LOCAL_PORT" <<'PY'
import socket, struct, sys
with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=15) as sock:
    sock.sendall(struct.pack("!ii", 8, 80877103))
    answer = sock.recv(1)
if answer not in (b"S", b"N"):
    sys.exit(f"no Postgres answer: {answer!r}")
PY
}

deadline=$((SECONDS + READY_TIMEOUT_SECONDS))
until probe >"$dir/probe.log" 2>&1; do
  kill -0 "$pid" 2>/dev/null || fail "the cloudflared forwarder exited"
  [ "$SECONDS" -lt "$deadline" ] || fail "Postgres not reachable through the tunnel after ${READY_TIMEOUT_SECONDS}s"
  sleep 3
done

echo "PG_REPLICATION_TUNNEL=127.0.0.1:$LOCAL_PORT" >>"$GITHUB_ENV"
echo "Postgres reachable through the Cloudflare tunnel."
