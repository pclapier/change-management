#!/usr/bin/env bash
# Install Airflow 3.0.6 in Docker with the Beacon Airflow plugin.
# Sends lineage to the Remote Executor data ingress, not to GMS.
#
# Usage:
#   export BEACON_INGEST_TOKEN=bdi_...      # from Beacon: Remote Executor > Agent Detail > Ingestion token
#   ./install-airflow.sh --check            # checks only, changes nothing
#   ./install-airflow.sh                    # build, start, wait, unpause DAGs
#   ./install-airflow.sh --down             # stop and remove the containers
#
# Optional:
#   INGRESS_PORT=9001      host port of the Remote Executor ingress
#   AIRFLOW_UI_PORT=8089   host port for the Airflow UI

set -euo pipefail
cd "$(dirname "$0")"

INGRESS_PORT="${INGRESS_PORT:-9001}"
AIRFLOW_UI_PORT="${AIRFLOW_UI_PORT:-8089}"
MODE="${1:-install}"
FAILED=0

say()  { printf '\n== %s\n' "$1"; }
ok()   { printf '   ok    %s\n' "$1"; }
bad()  { printf '   FAIL  %s\n' "$1"; FAILED=1; }
info() { printf '         %s\n' "$1"; }

check_docker() {
  say "Docker"
  if ! command -v docker >/dev/null 2>&1; then bad "docker is not installed"; return; fi
  if ! docker info >/dev/null 2>&1; then bad "docker is installed but not running"; return; fi
  ok "docker is running"
  if docker compose version >/dev/null 2>&1; then ok "docker compose is available"; else bad "docker compose plugin is missing"; fi
}

check_wheels() {
  say "Plugin wheels"
  local plugin
  plugin=$(ls wheels/beacon_airflow_plugin-*.whl 2>/dev/null | head -1 || true)
  if [ -n "$plugin" ]; then ok "found $plugin"; else bad "wheels/beacon_airflow_plugin-*.whl is missing (pull the repo again)"; fi
}

check_token() {
  say "Ingestion token"
  if [ -z "${BEACON_INGEST_TOKEN:-}" ]; then
    bad "BEACON_INGEST_TOKEN is not set"
    info "export BEACON_INGEST_TOKEN=bdi_...   (do not write it into a file)"
    return
  fi
  case "$BEACON_INGEST_TOKEN" in
    bdi_*) ok "token starts with bdi_" ;;
    *)     bad "token must start with bdi_ (this looks like another kind of token)" ;;
  esac
}

check_executor() {
  say "Remote Executor ingress (port ${INGRESS_PORT})"
  local health
  health=$(curl -sk --max-time 5 "https://localhost:${INGRESS_PORT}/health" || true)
  if [ -z "$health" ]; then
    bad "nothing answers on https://localhost:${INGRESS_PORT}/health"
    info "start the Remote Executor first (see the student guide, part 2)"
    return
  fi
  ok "executor answered"
  if printf '%s' "$health" | grep -Eq '"ingestion_configured": *true'; then
    ok "ingestion is configured"
  else
    bad "ingestion is not configured: issue an ingestion token for this agent in Beacon"
  fi
  info "$health"
}

check_ports() {
  say "Local ports"
  if ! command -v lsof >/dev/null 2>&1; then
    info "lsof not found, skipping the port check"
  elif lsof -iTCP:"${AIRFLOW_UI_PORT}" -sTCP:LISTEN >/dev/null 2>&1; then
    if docker ps --format '{{.Names}}' | grep -q -- '-airflow-1$'; then
      ok "port ${AIRFLOW_UI_PORT} is used by this lab's Airflow (it will be recreated)"
    else
      bad "port ${AIRFLOW_UI_PORT} is used by another program"
    fi
  else
    ok "port ${AIRFLOW_UI_PORT} is free"
  fi
}

preflight() {
  check_docker
  check_wheels
  check_token
  check_executor
  check_ports
  if [ "$FAILED" -ne 0 ]; then
    printf '\nChecks failed. Fix the lines marked FAIL, then run again.\n'
    exit 1
  fi
  printf '\nAll checks passed.\n'
}

wait_for_airflow() {
  say "Waiting for Airflow (up to 4 minutes)"
  for _ in $(seq 1 48); do
    if docker compose exec -T airflow airflow dags list >/dev/null 2>&1; then ok "Airflow answers"; return 0; fi
    sleep 5
  done
  bad "Airflow did not become ready"
  info "look at: docker compose logs airflow | tail -50"
  exit 1
}

unpause_dags() {
  say "DAGs"
  local listed
  listed=$(docker compose exec -T airflow airflow dags list -o plain 2>/dev/null || true)
  for dag in csv_copy orders_report; do
    if printf '%s\n' "$listed" | grep -q "^${dag}[[:space:]]"; then
      docker compose exec -T airflow airflow dags unpause "$dag" >/dev/null 2>&1
      ok "found and unpaused $dag"
    else
      info "DAG $dag is not loaded. Is dags/$(printf '%s' "$dag")_dag.py in your repo?"
    fi
  done
  local errors
  errors=$(docker compose exec -T airflow airflow dags list-import-errors 2>/dev/null | grep -v 'No data found' | grep -v '^$' || true)
  if [ -n "$errors" ]; then bad "DAG import errors:"; printf '%s\n' "$errors" | head -8; fi
}

show_login() {
  say "Airflow login"
  info "URL: http://localhost:${AIRFLOW_UI_PORT}"
  local pw
  pw=$(docker compose exec -T airflow bash -c 'cat /opt/airflow/simple_auth_manager_passwords.json.generated 2>/dev/null' || true)
  if [ -n "$pw" ]; then info "user and password: $pw"; else info "find the password with: docker compose logs airflow | grep -i password"; fi
}

case "$MODE" in
  --check)
    preflight ;;
  --down)
    docker compose down
    ok "containers removed" ;;
  install|"")
    preflight
    say "Build the image"
    docker compose build
    say "Start Airflow"
    docker compose up -d --force-recreate
    wait_for_airflow
    unpause_dags
    show_login
    cat <<EOF

Next:
  1. Trigger the DAG:  docker compose exec airflow airflow dags trigger csv_copy
  2. Check the executor counter goes up:  curl -sk https://localhost:${INGRESS_PORT}/health
     (ingestion_accepted_total must increase)
  3. Look for the DAG and its lineage in Beacon.
EOF
    ;;
  *)
    echo "unknown option: $MODE"; echo "use: --check | --down | (no option)"; exit 2 ;;
esac
