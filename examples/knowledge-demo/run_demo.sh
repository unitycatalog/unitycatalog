#!/usr/bin/env bash
# Run the knowledge demo: build and start the server, load the retail data,
# sync the wiki, and run the eval. Prerequisites include Java/sbt, uv, Bun, and
# Rust/Cargo on PATH. The environment passes through to sbt and uv; the caller
# sets MAVEN_PROXY_URL (and UC_TOKEN when the server runs with auth).
set -euo pipefail

DEMO_DIR="$(dirname "$(readlink -f "$0")")"
REPO_DIR="$(dirname "$(dirname "$DEMO_DIR")")"
DATA_DIR="${UC_DEMO_DATA_DIR:-$DEMO_DIR/.data}"
# macOS has no realpath -m and no setsid. Under exec, perl's setsid keeps the recorded PID too.
DATA_DIR="$(realpath -m "$DATA_DIR" 2>/dev/null ||
  python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$DATA_DIR")"
SETSID=(setsid)
if ! command -v setsid >/dev/null 2>&1; then
  SETSID=(perl -e 'use POSIX; POSIX::setsid(); exec @ARGV or die "exec: $!"')
fi
HOME_DIR="$DATA_DIR/home"
PORT="${UC_PORT:-8080}"
URI="http://localhost:$PORT"
UI_DIR="$REPO_DIR/ui-new"
UI_SERVER_DIR="$UI_DIR/server"
UI_WEB_DIR="$UI_DIR/web"
BRIDGE_PORT="${UI_BRIDGE_PORT:-8081}"
BRIDGE_URI="http://localhost:$BRIDGE_PORT"
WEB_PORT="${UI_WEB_PORT:-5173}"
WEB_URI="http://localhost:$WEB_PORT"
BRIDGE_TARGET_DIR="${CARGO_TARGET_DIR:-$UI_SERVER_DIR/target}"
case "$BRIDGE_TARGET_DIR" in
  /*) ;;
  *) BRIDGE_TARGET_DIR="$UI_SERVER_DIR/$BRIDGE_TARGET_DIR" ;;
esac
BRIDGE_BIN="$BRIDGE_TARGET_DIR/debug/uc-ui-bridge"
KNOWLEDGE_DIR="$REPO_DIR/ai/knowledge"
PY="$KNOWLEDGE_DIR/.venv/bin/python"
SYNC_BIN="$KNOWLEDGE_DIR/.venv/bin/uc-knowledge"
SOURCE_NAME="Acme wiki"
GENERATE_FIXTURE_CATALOG="acme_fixture"
ANALYST_EMAIL="analyst@acme.example"

usage() {
  echo "usage: run_demo.sh <command> [args]
  up [--auth] [--server-only]
                   build server, bridge and web; server-only skips the UI toolchain.
                   --auth enables authorization, creates the analyst and writes its token
                   to $DATA_DIR/analyst.token
  down             stop the server, UI bridge and web app
  reset            stop the server, UI bridge and web app, then remove .data
  load             generate the retail data and load it into the catalog
  sync [--root DIR] [--force]
                   sync the wiki into the knowledge source
  showcase         load the larger acme_enterprise catalog, its domains and wiki, for browsing
                   the domain graph; needs a running server (up), and with --auth, UC_TOKEN
                   is the admin's. Safe to run again.
  generate [--catalog NAME]
                   generate snippets in the catalog's own source from its comments,
                   views and metric views; run it again and every item is UNCHANGED. The default
                   catalog is the fixture acme_fixture, which it creates; it refuses acme, whose
                   comments the eval reads. Needs a running server, and with --auth, UC_TOKEN
                   is the admin's. Not part of up, sync or eval.
  typed-pages-ui   load the typed-page UI demo, an invented ontology-demo domain over acme_enterprise's
                   tables; needs a running server with showcase loaded, and with --auth, UC_TOKEN
                   is the admin's. Safe to run again. Not part of up, sync, eval or test.
  derive-ontology --catalog NAME [args]
                   derive an ontology (a class per table, a property per column, a relationship
                   per foreign-key-like column) from the catalog's assets and import
                   it as typed pages; args are those of uc-knowledge-derive-ontology (--schema,
                   --domain, --dry-run, --publish, --emit-ttl PATH). It refuses
                   acme. Needs a running server, and with --auth, UC_TOKEN is the admin's. Not
                   part of up, sync or eval.
  eval <arm> [args]
                   run the eval for baseline, knowledge or knowledge-nohint
  export [--format turtle] [--filter expression]
                   export domains and pages to .data/export.ttl; UC_TOKEN must be an admin token.
                   The filter supports domain and page_type.
  ontology         dry-run, then import the sample ontology into a showcase domain
                   and publish its pages; needs a running server and `showcase` loaded
  test <group>     run the acceptance tests: knowledge-loop, domains-pages-ui, authorization,
                   ontology or all"
}

ensure_venv() {
  if [ ! -x "$PY" ]; then
    (cd "$KNOWLEDGE_DIR" && uv sync --all-extras)
  fi
}

require_ui_tools() {
  for tool in cargo bun; do
    if ! command -v "$tool" >/dev/null 2>&1; then
      echo "$tool is required on PATH to run the knowledge demo UI" >&2
      return 1
    fi
  done
}

write_mcp_configs() {
  "$PY" "$DEMO_DIR/eval/mcp_config.py" "$DATA_DIR/mcp" "$URI"
}

cmd_up() {
  local auth=()
  local server_only=false
  while [ $# -gt 0 ]; do
    case "$1" in
      --auth) auth=(--auth) ;;
      --server-only) server_only=true ;;
      *) echo "unknown up option: $1" >&2; exit 2 ;;
    esac
    shift
  done
  check_running_server_mode "${#auth[@]}"
  # Data from the other authorization mode must stop up before anything starts or writes:
  # the acme catalog a plain up loads has no owner, so up --auth against it fails late with
  # 403s, and the reverse mints tokens and grants against a server that never checks them.
  # down leaves the conf copy in the home naming the mode the data was created with.
  if [ -f "$HOME_DIR/etc/conf/server.properties" ]; then
    local stored_mode
    stored_mode="$(server_authorization_mode)"
    if [ "${#auth[@]}" -gt 0 ] && [ "$stored_mode" != enable ]; then
      echo "the demo data in $DATA_DIR was created with authorization disabled; run ./run_demo.sh reset first to start over with --auth" >&2
      exit 1
    fi
    if [ "${#auth[@]}" -eq 0 ] && [ "$stored_mode" = enable ]; then
      echo "the demo data in $DATA_DIR was created with authorization enabled; run ./run_demo.sh reset first to start over without authorization" >&2
      exit 1
    fi
  fi
  if [ "$server_only" = false ]; then
    require_ui_tools
  fi
  mkdir -p "$DATA_DIR"
  if ! server_is_up; then
    (cd "$REPO_DIR" && ./build/sbt server/package)
    ensure_venv
    # Stale pid files from a crash would fail the startup checks below.
    rm -f "$HOME_DIR/server.pid" "$HOME_DIR/launcher.pid"
    # exec keeps the recorded PID on the isolated launcher process group so
    # `down` can stop the launcher and its JVM together.
    (
      cd "$DEMO_DIR"
      exec "${SETSID[@]}" env UC_KNOWLEDGE_DEMO_SERVER="$DATA_DIR" "$PY" setup/uc_server.py \
        --home "$HOME_DIR" --port "$PORT" ${auth[@]+"${auth[@]}"}
    ) >>"$DATA_DIR/uc_server.out" 2>&1 &
    echo $! >"$DATA_DIR/pids"
    # Wait for the server before loading. Readiness is the JVM's pid file naming
    # a live UnityCatalogServer AND GET / answering; anything else fails fast.
    # A failing launcher writes and removes its pid file within milliseconds,
    # so the wait also watches the launcher's own pid from the first iteration.
    local spawned_pid launcher_pid waited
    spawned_pid="$(cat "$DATA_DIR/pids")"
    waited=0
    until [ -f "$HOME_DIR/launcher.pid" ]; do
      if ! kill -0 "$spawned_pid" 2>/dev/null; then
        echo "the server launcher exited; $DATA_DIR/uc_server.out:" >&2
        tail -5 "$DATA_DIR/uc_server.out" >&2
        exit 1
      fi
      if [ "$waited" -ge 10 ]; then
        echo "the server launcher never started; $DATA_DIR/uc_server.out:" >&2
        tail -5 "$DATA_DIR/uc_server.out" >&2
        exit 1
      fi
      sleep 1
      waited=$((waited + 1))
    done
    launcher_pid="$(cat "$HOME_DIR/launcher.pid" 2>/dev/null || true)"
    waited=0
    until server_is_up; do
      if ! kill -0 "$launcher_pid" 2>/dev/null; then
        echo "the server launcher exited; $DATA_DIR/uc_server.out:" >&2
        tail -5 "$DATA_DIR/uc_server.out" >&2
        exit 1
      fi
      if [ "$waited" -ge 120 ]; then
        echo "the server did not become ready in 120s; see $DATA_DIR/uc_server.out" >&2
        exit 1
      fi
      sleep 1
      waited=$((waited + 1))
    done
  fi
  rm -rf "$DATA_DIR/wiki"
  cp -r "$DEMO_DIR/wiki" "$DATA_DIR/wiki"
  if [ "${#auth[@]}" -gt 0 ]; then
    export UC_TOKEN="$(admin_token)"
  fi
  cmd_load
  if [ "${#auth[@]}" -gt 0 ]; then
    setup_analyst
    # The knowledge arm reads as the analyst, so it sees what the analyst may read.
    UC_TOKEN="$(cat "$DATA_DIR/analyst.token")" write_mcp_configs
  else
    write_mcp_configs
  fi
  if [ "$server_only" = false ]; then
    ensure_ui
    if [ "${#auth[@]}" -gt 0 ]; then
      echo "UI sign-in: open $WEB_URI/login and paste $DATA_DIR/analyst.token (analyst), or the output of bin/uc-admin-token run in $HOME_DIR (admin)"
    fi
  fi
}

# The authorization mode the server in the home runs with, from the copy of its conf it was started
# from. down leaves that copy in the home, so the file names the mode of the last start. A home that
# was never started has no copy and reads as disable.
server_authorization_mode() {
  if grep -qx 'server.authorization=enable' "$HOME_DIR/etc/conf/server.properties" 2>/dev/null; then
    echo enable
  else
    echo disable
  fi
}

# A running server keeps the mode it started with. up refuses a request for the other mode, rather
# than mint tokens and grants against a server that doesn't check them, or the reverse.
check_running_server_mode() {
  local want_auth="$1"
  if ! server_is_up; then
    return 0
  fi
  local mode
  mode="$(server_authorization_mode)"
  if [ "$want_auth" -gt 0 ] && [ "$mode" != enable ]; then
    echo "a server without authorization is running; run ./run_demo.sh down, then ./run_demo.sh reset, to start over with --auth" >&2
    exit 1
  fi
  if [ "$want_auth" -eq 0 ] && [ "$mode" = enable ]; then
    echo "a server with authorization is running; use up --auth, or run ./run_demo.sh down, then ./run_demo.sh reset, to start over without authorization" >&2
    exit 1
  fi
  echo "UC server already running with authorization $mode; reusing it"
}

# macOS has no /proc, so the process checks use ps and lsof there.
process_command() {
  if [ -d /proc/self ]; then
    tr '\0' ' ' <"/proc/$1/cmdline" 2>/dev/null
  else
    ps -ww -o command= -p "$1" 2>/dev/null
  fi
}

pid_is_server() {
  local cmdline=""
  cmdline="$(process_command "$1")" || return 1
  case "$cmdline" in
    *UnityCatalogServer*) process_cwd_is "$1" "$HOME_DIR" ;;
    *) return 1 ;;
  esac
}

# True when the PID is this demo's UC Python launcher.
pid_is_launcher() {
  local cmdline=""
  cmdline="$(process_command "$1")" || return 1
  case "$cmdline" in
    *"setup/uc_server.py --home $HOME_DIR"*) process_cwd_is "$1" "$DEMO_DIR" ;;
    *) return 1 ;;
  esac
}

server_is_up() {
  local server_pid
  [ -f "$HOME_DIR/server.pid" ] || return 1
  server_pid="$(cat "$HOME_DIR/server.pid" 2>/dev/null)" || return 1
  kill -0 "$server_pid" 2>/dev/null || return 1
  pid_is_server "$server_pid" || return 1
  curl -sf -o /dev/null "$URI/"
}

process_cwd_is() {
  local cwd
  if [ -d /proc/self ]; then
    cwd="$(readlink -f "/proc/$1/cwd" 2>/dev/null)"
  else
    cwd="$(lsof -a -p "$1" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')"
  fi
  [ "$cwd" = "$2" ]
}

process_env_is() {
  if [ -d /proc/self ]; then
    grep -Fxq "$2=$3" < <(tr '\0' '\n' <"/proc/$1/environ" 2>/dev/null)
  else
    case " $(ps -Eww -o command= -p "$1" 2>/dev/null) " in
      *" $2=$3 "*) return 0 ;;
      *) return 1 ;;
    esac
  fi
}

pid_is_bridge() {
  local cmdline=""
  cmdline="$(process_command "$1")" || return 1
  case "$cmdline" in
    *uc-ui-bridge*)
      process_cwd_is "$1" "$UI_SERVER_DIR" && process_env_is "$1" UC_KNOWLEDGE_DEMO_BRIDGE "$DATA_DIR"
      ;;
    *) return 1 ;;
  esac
}

pid_is_web() {
  local cmdline=""
  cmdline="$(process_command "$1")" || return 1
  case "$cmdline" in
    *"bun run dev"* | *vite*)
      process_cwd_is "$1" "$UI_WEB_DIR" && process_env_is "$1" UC_KNOWLEDGE_DEMO_WEB "$DATA_DIR"
      ;;
    *) return 1 ;;
  esac
}

bridge_is_up() {
  local bridge_pid
  [ -f "$DATA_DIR/bridge.pid" ] || return 1
  bridge_pid="$(cat "$DATA_DIR/bridge.pid" 2>/dev/null)" || return 1
  kill -0 "$bridge_pid" 2>/dev/null || return 1
  pid_is_bridge "$bridge_pid" || return 1
  curl -sf -o /dev/null "$BRIDGE_URI/healthz"
}

web_is_up() {
  local web_pid
  [ -f "$DATA_DIR/web.pid" ] || return 1
  web_pid="$(cat "$DATA_DIR/web.pid" 2>/dev/null)" || return 1
  kill -0 "$web_pid" 2>/dev/null || return 1
  pid_is_web "$web_pid" || return 1
  curl -sf -o /dev/null "$WEB_URI/"
}

ensure_ui_dependencies() {
  if [ ! -d "$UI_WEB_DIR/node_modules" ]; then
    (cd "$UI_WEB_DIR" && bun install --frozen-lockfile)
  fi
  if [ ! -x "$UI_WEB_DIR/node_modules/.bin/vite" ]; then
    echo "ui-new web dependencies are incomplete; install them before running the demo" >&2
    return 1
  fi
}

build_bridge() {
  (cd "$UI_SERVER_DIR" && cargo build --locked)
  if [ ! -x "$BRIDGE_BIN" ]; then
    echo "bridge build did not create $BRIDGE_BIN" >&2
    return 1
  fi
}

bridge_source_fingerprint() {
  find "$UI_SERVER_DIR/src" "$UI_SERVER_DIR/build.rs" "$UI_SERVER_DIR/Cargo.toml" \
    "$UI_SERVER_DIR/Cargo.lock" "$UI_DIR/proto" "$UI_DIR/buf.yaml" "$UI_DIR/buf.lock" \
    -type f -exec sha256sum {} + |
    sort | sha256sum | cut -d' ' -f1
}

web_generation_fingerprint() {
  find "$UI_DIR/proto" "$UI_DIR/buf.yaml" "$UI_DIR/buf.lock" "$UI_DIR/buf.gen.yaml" \
    -type f -exec sha256sum {} + |
    sort | sha256sum | cut -d' ' -f1
}

run_web_generate() {
  (cd "$UI_WEB_DIR" && bun run generate)
  web_generation_fingerprint >"$DATA_DIR/web.inputs"
}

ensure_web_generated() {
  local saved current
  current="$(web_generation_fingerprint)"
  if [ ! -d "$UI_WEB_DIR/src/gen" ] || [ ! -f "$DATA_DIR/web.inputs" ]; then
    run_web_generate
    return
  fi
  saved="$(cat "$DATA_DIR/web.inputs")"
  if [ "$saved" != "$current" ]; then
    run_web_generate
  fi
}

bridge_needs_restart() {
  local saved current
  if [ ! -f "$DATA_DIR/bridge.inputs" ]; then
    [ "$BRIDGE_BIN" -nt "$DATA_DIR/bridge.pid" ]
    return
  fi
  saved="$(cat "$DATA_DIR/bridge.inputs")"
  current="$(bridge_source_fingerprint)"
  [ "$saved" != "$current" ]
}

start_bridge() {
  rm -f "$DATA_DIR/bridge.pid"
  local ui_auth=false; [ "$(server_authorization_mode)" = enable ] && ui_auth=true
  (
    cd "$UI_SERVER_DIR"
    exec "${SETSID[@]}" env UC_SERVER="$URI" PORT="$BRIDGE_PORT" UI_AUTH_ENABLED="$ui_auth" \
      UC_KNOWLEDGE_DEMO_BRIDGE="$DATA_DIR" "$BRIDGE_BIN"
  ) >>"$DATA_DIR/ui_bridge.out" 2>&1 &
  echo $! >"$DATA_DIR/bridge.pid"
  local bridge_pid waited=0
  bridge_pid="$(cat "$DATA_DIR/bridge.pid")"
  until bridge_is_up; do
    if ! kill -0 "$bridge_pid" 2>/dev/null; then
      echo "the UI bridge exited; $DATA_DIR/ui_bridge.out:" >&2
      tail -10 "$DATA_DIR/ui_bridge.out" >&2
      return 1
    fi
    if [ "$waited" -ge 30 ]; then
      echo "the UI bridge did not become ready in 30s; see $DATA_DIR/ui_bridge.out" >&2
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
  bridge_source_fingerprint >"$DATA_DIR/bridge.inputs"
  echo "UI bridge ready on port $BRIDGE_PORT"
}

start_web() {
  rm -f "$DATA_DIR/web.pid"
  (
    cd "$UI_WEB_DIR"
    exec "${SETSID[@]}" env VITE_API_TARGET="$BRIDGE_URI" UC_KNOWLEDGE_DEMO_WEB="$DATA_DIR" \
      bun run dev -- --port "$WEB_PORT" --strictPort
  ) >>"$DATA_DIR/web.out" 2>&1 &
  echo $! >"$DATA_DIR/web.pid"
  local web_pid waited=0
  web_pid="$(cat "$DATA_DIR/web.pid")"
  until web_is_up; do
    if ! kill -0 "$web_pid" 2>/dev/null; then
      echo "the web dev server exited; $DATA_DIR/web.out:" >&2
      tail -10 "$DATA_DIR/web.out" >&2
      return 1
    fi
    if [ "$waited" -ge 60 ]; then
      echo "the web app did not become ready in 60s; see $DATA_DIR/web.out" >&2
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
  echo "web app ready at $WEB_URI"
}

ensure_ui() {
  local ui_was_running=false
  ensure_ui_dependencies
  ensure_web_generated
  build_bridge
  if bridge_is_up; then
    if web_is_up; then
      ui_was_running=true
    fi
    if bridge_needs_restart; then
      stop_process_group "$(cat "$DATA_DIR/bridge.pid")" bridge
      start_bridge
      ui_was_running=false
      echo "UI bridge restarted after source changes"
    elif [ ! -f "$DATA_DIR/bridge.inputs" ]; then
      bridge_source_fingerprint >"$DATA_DIR/bridge.inputs"
    fi
  else
    start_bridge
  fi
  if ! web_is_up; then
    start_web
    ui_was_running=false
  fi
  if [ "$ui_was_running" = true ]; then
    echo "UI already running at $WEB_URI"
  else
    echo "UI available at $WEB_URI"
  fi
}

process_group_id() {
  local pgid
  pgid="$(ps -o pgid= -p "$1" 2>/dev/null | tr -d ' ')"
  [ -n "$pgid" ] || return 1
  printf '%s\n' "$pgid"
}

process_group_is_ours() {
  local pgid="$1" kind="$2" marker expected_cwd alternate_cwd member
  local launcher_pid server_pid
  case "$kind" in
    bridge) marker=UC_KNOWLEDGE_DEMO_BRIDGE; expected_cwd="$UI_SERVER_DIR"; alternate_cwd="" ;;
    web) marker=UC_KNOWLEDGE_DEMO_WEB; expected_cwd="$UI_WEB_DIR"; alternate_cwd="" ;;
    server) marker=UC_KNOWLEDGE_DEMO_SERVER; expected_cwd="$DEMO_DIR"; alternate_cwd="$HOME_DIR" ;;
    *) return 1 ;;
  esac
  launcher_pid="$(cat "$HOME_DIR/launcher.pid" 2>/dev/null || true)"
  server_pid="$(cat "$HOME_DIR/server.pid" 2>/dev/null || true)"
  for member in $(ps -eo pid=,pgid= | awk -v pgid="$pgid" '$2 == pgid { print $1 }'); do
    if process_env_is "$member" "$marker" "$DATA_DIR"; then
      if process_cwd_is "$member" "$expected_cwd" ||
        { [ -n "$alternate_cwd" ] && process_cwd_is "$member" "$alternate_cwd"; }; then
        return 0
      fi
    fi
    if [ "$kind" = server ]; then
      if [ "$member" = "$launcher_pid" ] && pid_is_launcher "$member"; then
        return 0
      fi
      if [ "$member" = "$server_pid" ] && pid_is_server "$member"; then
        return 0
      fi
    fi
  done
  return 1
}

process_group_alive() {
  ps -eo pgid=,stat= | awk -v pgid="$1" '$1 == pgid && $2 !~ /^Z/ { alive = 1 } END { exit !alive }'
}

stop_process_group() {
  local pid="$1" kind="$2" waited=0
  [ -n "$pid" ] || return 0
  process_group_alive "$pid" || return 0
  if ! process_group_is_ours "$pid" "$kind"; then
    echo "process group $pid is not the demo $kind; left alone" >&2
    return 0
  fi
  kill -TERM -- "-$pid" 2>/dev/null || true
  while process_group_alive "$pid" && [ "$waited" -lt 10 ]; do
    sleep 1
    waited=$((waited + 1))
  done
  if process_group_alive "$pid"; then
    kill -KILL -- "-$pid" 2>/dev/null || true
    waited=0
    while process_group_alive "$pid" && [ "$waited" -lt 5 ]; do
      sleep 1
      waited=$((waited + 1))
    done
    if process_group_alive "$pid"; then
      echo "demo $kind process group $pid remains after SIGKILL" >&2
    fi
  fi
}

port_is_open() {
  (exec 3<>"/dev/tcp/127.0.0.1/$1") >/dev/null 2>&1
}

wait_for_server_port_free() {
  local waited=0
  while port_is_open "$PORT"; do
    if [ "$waited" -ge 15 ]; then
      echo "UC server port $PORT is still in use after shutdown" >&2
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
}

stop_server() {
  local launcher_pid server_pid spawned_pid candidate group_pid=""
  launcher_pid="$(cat "$HOME_DIR/launcher.pid" 2>/dev/null || true)"
  server_pid="$(cat "$HOME_DIR/server.pid" 2>/dev/null || true)"
  if [ -n "$launcher_pid" ]; then
    candidate="$(process_group_id "$launcher_pid" 2>/dev/null || true)"
    if [ -n "$candidate" ] && process_group_is_ours "$candidate" server; then
      group_pid="$candidate"
    fi
  fi
  if [ -z "$group_pid" ] && [ -n "$server_pid" ]; then
    candidate="$(process_group_id "$server_pid" 2>/dev/null || true)"
    if [ -n "$candidate" ] && process_group_is_ours "$candidate" server; then
      group_pid="$candidate"
    fi
  fi
  if [ -z "$group_pid" ] && [ -f "$DATA_DIR/pids" ]; then
    spawned_pid="$(head -1 "$DATA_DIR/pids" 2>/dev/null || true)"
    if [ -n "$spawned_pid" ]; then
      candidate="$(process_group_id "$spawned_pid" 2>/dev/null || true)"
      if [ -n "$candidate" ] && process_group_is_ours "$candidate" server; then
        group_pid="$candidate"
      fi
    fi
  fi
  if [ -n "$group_pid" ] && process_group_alive "$group_pid"; then
    if process_group_is_ours "$group_pid" server; then
      stop_process_group "$group_pid" server
      wait_for_server_port_free
    else
      echo "process group $group_pid is not the demo server; left alone" >&2
    fi
  fi
  rm -f "$HOME_DIR/server.pid" "$HOME_DIR/launcher.pid" "$DATA_DIR/pids"
}

cmd_down() {
  if [ -f "$DATA_DIR/web.pid" ]; then
    stop_process_group "$(cat "$DATA_DIR/web.pid" 2>/dev/null || true)" web
    rm -f "$DATA_DIR/web.pid"
  fi
  if [ -f "$DATA_DIR/bridge.pid" ]; then
    stop_process_group "$(cat "$DATA_DIR/bridge.pid" 2>/dev/null || true)" bridge
    rm -f "$DATA_DIR/bridge.pid"
  fi
  stop_server
}

cmd_reset() {
  cmd_down
  rm -rf "$DATA_DIR"
}

# The admin token, from the server's home, where the server's key lives.
admin_token() {
  (cd "$HOME_DIR" && "$REPO_DIR/bin/uc-admin-token")
}

# A 24-hour token for the analyst, signed with the server's key in the home.
analyst_token() {
  (cd "$HOME_DIR" && java -cp "$(cat "$REPO_DIR/server/target/classpath")" \
    "$DEMO_DIR/setup/DevToken.java" "$ANALYST_EMAIL")
}

# Creates the analyst and grants it USE CATALOG on acme, USE SCHEMA on acme.sales, and SELECT on
# orders and customers only, so refunds stay unreadable to it. Safe to run again.
create_analyst() {
  (cd "$DEMO_DIR" && "$PY" - "$URI" "$UC_TOKEN" "$ANALYST_EMAIL" <<'PY'
import json
import sys
import urllib.error
import urllib.request

uri, token, email = sys.argv[1], sys.argv[2], sys.argv[3]


def call(method, path, body):
    request = urllib.request.Request(
        uri + path,
        data=json.dumps(body).encode(),
        method=method,
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request):
            return
    except urllib.error.HTTPError as error:
        text = error.read().decode()
        if method == "POST" and "already" in text.lower():
            return
        raise SystemExit(f"{method} {path} failed: {error.code} {text[:300]}")


call(
    "POST",
    "/api/1.0/unity-control/scim2/Users",
    {"displayName": "Analyst", "emails": [{"value": email, "primary": True}]},
)
grants = [
    ("catalog", "acme", "USE CATALOG"),
    ("schema", "acme.sales", "USE SCHEMA"),
    ("table", "acme.sales.orders", "SELECT"),
    ("table", "acme.sales.customers", "SELECT"),
]
for kind, name, privilege in grants:
    call(
        "PATCH",
        f"/api/2.1/unity-catalog/permissions/{kind}/{name}",
        {"changes": [{"principal": email, "add": [privilege], "remove": []}]},
    )
print(f"analyst {email} granted: {', '.join(g[2] for g in grants)}")
PY
  )
}

setup_analyst() {
  create_analyst
  analyst_token >"$DATA_DIR/analyst.token"
  chmod 600 "$DATA_DIR/analyst.token"
  echo "analyst token written to $DATA_DIR/analyst.token"
}

cmd_load() {
  ensure_venv
  (cd "$DEMO_DIR" && PYTHONPATH="$DEMO_DIR/data:$DEMO_DIR/setup" "$PY" - "$URI" "$DATA_DIR/retail" <<'PY'
import os
import sys
from pathlib import Path

import generate_retail
import load_catalog
from unitycatalog.knowledge.client import KnowledgeClient

uri, out_dir = sys.argv[1], Path(sys.argv[2])
data = generate_retail.generate_retail(out_dir)
load_catalog.load_catalog(KnowledgeClient(uri, os.environ.get("UC_TOKEN")), data)
print("loaded", ", ".join(sorted(data)))
PY
  )
}

cmd_sync() {
  if [ "$(server_authorization_mode)" = enable ] && [ -z "${UC_TOKEN:-}" ]; then
    echo "sync: set UC_TOKEN to the admin's token when authorization is enabled" >&2
    return 2
  fi
  ensure_venv
  local root="$DATA_DIR/wiki"
  local force=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --root) root="$2"; shift 2 ;;
      --force) force=(--force); shift ;;
      *) echo "unknown sync option: $1" >&2; exit 2 ;;
    esac
  done
  local source
  source=$(cd "$DEMO_DIR" && PYTHONPATH="$DEMO_DIR/setup" "$PY" - "$URI" "$SOURCE_NAME" <<'PY'
import os
import sys

from load_catalog import ensure_source
from unitycatalog.knowledge.client import KnowledgeClient

client = KnowledgeClient(sys.argv[1], os.environ.get("UC_TOKEN"))
print(ensure_source(client, sys.argv[2]))
PY
  )
  (cd "$DEMO_DIR" && "$SYNC_BIN" sync markdown_folder --source "$source" \
    --option "root=$root" --option "base_url=https://wiki.acme.example" \
    --uri "$URI" ${force[@]+"${force[@]}"})
}

cmd_showcase() {
  ensure_venv
  if ! server_is_up; then
    echo "showcase needs the server at $URI; run up first" >&2
    exit 1
  fi
  if [ "$(server_authorization_mode)" = enable ] && [ -z "${UC_TOKEN:-}" ]; then
    echo "showcase: this server runs with authorization, so set UC_TOKEN to the admin's token (bin/uc-admin-token)" >&2
    exit 2
  fi
  echo "note: ontology search can see showcase knowledge; run the eval on a stack without showcase data" >&2
  (cd "$DEMO_DIR" && PYTHONPATH="$DEMO_DIR/data:$DEMO_DIR/setup" "$PY" - "$URI" "$DATA_DIR/showcase" <<'PY'
import os
import sys
from pathlib import Path

import generate_showcase
import load_showcase
from unitycatalog.knowledge.client import KnowledgeClient

uri, out_dir = sys.argv[1], Path(sys.argv[2])
client = KnowledgeClient(uri, os.environ.get("UC_TOKEN"))
generated = generate_showcase.generate_showcase(out_dir)
manifest = load_showcase.load_manifest(generated["pages"])
load_showcase.load_showcase(client, generated["data"])
source = load_showcase.ensure_showcase_source(client)
report = load_showcase.sync_showcase(client, source, generated["wiki"], uri)
for outcome, count in report.counts.items():
    print(outcome, count)
if report.failures:
    raise RuntimeError(f"showcase wiki sync failed: {report.failures}")
glossary = load_showcase.sync_glossary(client, Path("data/showcase_glossary.csv"))
if glossary.failures:
    raise RuntimeError(f"showcase glossary sync failed: {glossary.failures}")
print("glossary snippets", sum(glossary.counts.values()))
curated = load_showcase.load_curated_pages(client, manifest)
print("curated pages created", curated["created"], "updated", curated["updated"],
      "links added", curated["links_added"], "removed", curated["links_removed"])
print("published", load_showcase.publish_half(client, generated["wiki"], manifest), "pages")
for line in load_showcase.summary_lines(client, source, generated["data"]):
    print(line)
PY
  )
}

cmd_ontology() {
  ensure_venv
  if ! server_is_up; then
    echo "ontology needs the server at $URI; run up first" >&2
    exit 1
  fi
  if [ "$(server_authorization_mode)" = enable ] && [ -z "${UC_TOKEN:-}" ]; then
    echo "ontology: this server runs with authorization, so set UC_TOKEN to the admin's token (bin/uc-admin-token)" >&2
    exit 2
  fi
  # A venv made before the rdf extra existed lacks rdflib.
  if ! "$PY" -c "import rdflib" >/dev/null 2>&1; then
    (cd "$KNOWLEDGE_DIR" && uv sync --all-extras)
  fi
  (cd "$DEMO_DIR" && PYTHONPATH="$DEMO_DIR/setup" "$PY" - "$URI" <<'PY'
import os
import sys
from pathlib import Path

from unitycatalog.knowledge.client import KnowledgeClient
from unitycatalog.knowledge.connectors.rdf import import_rdf, print_report
from unitycatalog.knowledge.errors import KnowledgeApiError

uri = sys.argv[1]
client = KnowledgeClient(uri, os.environ.get("UC_TOKEN"))
try:
    client.get_domain("customers")
except KnowledgeApiError:
    print("the showcase domain 'customers' is missing; run `run_demo.sh showcase` first", file=sys.stderr)
    sys.exit(2)
ontology = Path("ontology/acme-enterprise.ttl")
print("dry run:")
report = import_rdf(ontology, uri, os.environ.get("UC_TOKEN"),
                    domain="customers", dry_run=True, client=client)
print_report(report, dry_run=True)
print("import:")
report = import_rdf(ontology, uri, os.environ.get("UC_TOKEN"),
                    domain="customers", publish=True, client=client)
print_report(report, dry_run=False)
sys.exit(1 if report.failures else 0)
PY
  )
}

cmd_generate() {
  local catalog="$GENERATE_FIXTURE_CATALOG"
  while [ $# -gt 0 ]; do
    case "$1" in
      --catalog)
        if [ $# -lt 2 ] || [ -z "$2" ]; then
          echo "--catalog needs a catalog name" >&2
          exit 2
        fi
        catalog="$2"
        shift 2
        ;;
      *) echo "unknown generate option: $1" >&2; exit 2 ;;
    esac
  done
  if [ "$(printf '%s' "$catalog" | tr '[:upper:]' '[:lower:]')" = acme ]; then
    echo "generate refuses the acme catalog: its comments feed the eval's baseline arm, so the generator never reads or writes it; use $GENERATE_FIXTURE_CATALOG (the default) or another catalog" >&2
    exit 2
  fi
  ensure_venv
  if ! server_is_up; then
    echo "generate needs the server at $URI; run up first" >&2
    exit 1
  fi
  if [ "$(server_authorization_mode)" = enable ] && [ -z "${UC_TOKEN:-}" ]; then
    echo "generate: this server runs with authorization, so set UC_TOKEN to the admin's token (bin/uc-admin-token)" >&2
    exit 2
  fi
  if [ "$catalog" = "$GENERATE_FIXTURE_CATALOG" ]; then
    (cd "$DEMO_DIR" && PYTHONPATH="$DEMO_DIR/setup" "$PY" - "$URI" "$DATA_DIR/generator-fixture" <<'PY'
import os
import sys
from pathlib import Path

import load_generator_fixture
from unitycatalog.knowledge.client import KnowledgeClient

client = KnowledgeClient(sys.argv[1], os.environ.get("UC_TOKEN"))
load_generator_fixture.load_generator_fixture(client, Path(sys.argv[2]))
print("fixture catalog", load_generator_fixture.CATALOG, "ready")
PY
    )
  fi
  (cd "$DEMO_DIR" && "$PY" -m unitycatalog.knowledge.generators.catalog_metadata \
    --catalog "$catalog" --uri "$URI")
}

cmd_typed_pages_ui() {
  ensure_venv
  if ! server_is_up; then
    echo "typed-pages-ui needs the server at $URI; run up first" >&2
    exit 1
  fi
  if [ "$(server_authorization_mode)" = enable ] && [ -z "${UC_TOKEN:-}" ]; then
    echo "typed-pages-ui: this server runs with authorization, so set UC_TOKEN to the admin's token (bin/uc-admin-token)" >&2
    exit 2
  fi
  (cd "$DEMO_DIR" && PYTHONPATH="$DEMO_DIR/data:$DEMO_DIR/setup" "$PY" - "$URI" <<'PYEOF'
import os
import sys

import load_typed_pages_ui
from unitycatalog.knowledge.client import KnowledgeClient

client = KnowledgeClient(sys.argv[1], os.environ.get("UC_TOKEN"))
for name, resource in load_typed_pages_ui.load_typed_pages_ui(client).items():
    print(name, resource)
PYEOF
  )
}

cmd_derive_ontology() {
  local catalog="" prev=""
  for arg in "$@"; do
    [ "$prev" = --catalog ] && catalog="$arg"
    case "$arg" in --catalog=*) catalog="${arg#--catalog=}" ;; esac
    prev="$arg"
  done
  if [ -z "$catalog" ]; then
    echo "derive-ontology needs --catalog NAME" >&2
    exit 2
  fi
  if [ "$(printf '%s' "$catalog" | tr '[:upper:]' '[:lower:]')" = acme ]; then
    echo "derive-ontology refuses the acme catalog: it is the eval's catalog, so nothing derived is ever written for it; use another catalog" >&2
    exit 2
  fi
  ensure_venv
  if ! server_is_up; then
    echo "derive-ontology needs the server at $URI; run up first" >&2
    exit 1
  fi
  if [ "$(server_authorization_mode)" = enable ] && [ -z "${UC_TOKEN:-}" ]; then
    echo "derive-ontology: this server runs with authorization, so set UC_TOKEN to the admin's token (bin/uc-admin-token)" >&2
    exit 2
  fi
  # A venv made before the rdf extra existed lacks rdflib.
  if ! "$PY" -c "import rdflib" >/dev/null 2>&1; then
    (cd "$KNOWLEDGE_DIR" && uv sync --all-extras)
  fi
  (cd "$DEMO_DIR" && "$PY" -m unitycatalog.knowledge.generators.derive_ontology --uri "$URI" "$@")
}

cmd_eval() {
  local arm="${1:-}"
  case "$arm" in
    baseline | knowledge | knowledge-nohint) shift ;;
    *) usage >&2; exit 2 ;;
  esac
  ensure_venv
  local token="" config_arm="$arm"
  if [ "$(server_authorization_mode)" = enable ]; then
    if [ -n "${UC_ANALYST_TOKEN:-}" ]; then
      token="$UC_ANALYST_TOKEN"
    elif [ -s "$DATA_DIR/analyst.token" ]; then
      token="$(cat "$DATA_DIR/analyst.token")"
    else
      echo "eval needs UC_ANALYST_TOKEN or $DATA_DIR/analyst.token; run up --auth first" >&2
      return 1
    fi
  fi
  [ "$config_arm" != knowledge-nohint ] || config_arm=knowledge
  UC_AGENT_TOKEN="$token" UC_TOKEN="$token" write_mcp_configs
  (cd "$DEMO_DIR" && UC_AGENT_TOKEN="$token" "$PY" eval/run_eval.py --arm "$arm" --uri "$URI" --mcp-config "$DATA_DIR/mcp/$config_arm.json" "$@")
}

cmd_export() (
  local format=turtle filter=""
  while [ $# -gt 0 ]; do
    case "$1" in
      --format)
        [ $# -ge 2 ] || { echo "--format requires turtle" >&2; exit 2; }
        format="$2"; shift ;;
      --filter)
        [ $# -ge 2 ] || { echo "--filter requires an expression" >&2; exit 2; }
        filter="$2"; shift ;;
      *) echo "unknown export option: $1" >&2; exit 2 ;;
    esac
    shift
  done
  format="$(printf '%s' "$format" | tr '[:upper:]' '[:lower:]')"
  case "$format" in
    turtle) ;;
    *) echo "--format requires turtle" >&2; exit 2 ;;
  esac
  local token="${UC_TOKEN:-}"
  if [ "$(server_authorization_mode)" = enable ] && [ -z "$token" ]; then
    echo "export: set UC_TOKEN to the admin's token when authorization is enabled" >&2
    return 2
  fi
  ensure_venv
  local suffix=ttl
  local out="$DATA_DIR/export.$suffix" tmp="$DATA_DIR/export.$suffix.tmp" page="$DATA_DIR/export.page"
  local page_token="" next="" args=(-sSf -G) header=""
  mkdir -p "$DATA_DIR"
  trap 'rm -f "$tmp" "$page" ${header:+"$header"}' EXIT
  args+=(--data-urlencode "format=TURTLE")
  [ -n "$filter" ] && args+=(--data-urlencode "filter=$filter")
  if [ -n "$token" ]; then
    header="$(mktemp "$DATA_DIR/.export-header.XXXXXX")"
    printf 'Authorization: Bearer %s\n' "$token" >"$header"
    args+=(-H "@$header")
  fi
  : >"$tmp"
  while :; do
    if [ -n "$page_token" ]; then
      curl "${args[@]}" --data-urlencode "page_token=$page_token" \
        "$URI/api/2.1/unity-catalog/knowledge/export" >"$page"
    else
      curl "${args[@]}" "$URI/api/2.1/unity-catalog/knowledge/export" >"$page"
    fi
    # Writes the page's lines to the export, without its end line, and prints the next token. The
    # final page keeps its end line.
    next="$(cd "$DEMO_DIR" && "$PY" -I - "$page" "$tmp" "$format" <<'PY'
import re
import sys

with open(sys.argv[1], "rb") as page:
    data = page.read()
if not data.endswith(b"\n"):
    raise ValueError("Export page must end with a newline")
lines = data[:-1].split(b"\n")
match = re.fullmatch(rb'\[\] a uc:ExportPage(?: ; uc:nextPageToken "([A-Za-z0-9_-]+)")? \.', lines[-1])
if not match:
    raise ValueError("Turtle page is missing its ExportPage statement")
token = (match.group(1) or b"").decode("ascii")
with open(sys.argv[2], "ab") as out:
    for line in lines[:-1]:
        out.write(line + b"\n")
    if not token:
        out.write(lines[-1] + b"\n")
print(token)
PY
)"
    [ -n "$next" ] || break
    if [ "$next" = "$page_token" ]; then
      echo "the export repeated page token $next; stopping" >&2
      return 1
    fi
    page_token="$next"
  done
  mv "$tmp" "$out"
  echo "exported $(wc -l <"$out") lines to $out"
)

cmd_test() {
  local group="${1:-}"
  case "$group" in
    knowledge-loop | domains-pages-ui | authorization | ontology | all) ;;
    *) usage >&2; exit 2 ;;
  esac
  (cd "$REPO_DIR" && ./build/sbt server/package)
  ensure_venv
  # Everything but the knowledge loop runs the bridge tests, which drive the built ui-new/server.
  if [ "$group" != knowledge-loop ]; then
    require_ui_tools
    ensure_ui_dependencies
    build_bridge
  fi
  local marker=(-m "knowledge_loop")
  # domains-pages-ui reruns the knowledge loop too, so it can't break it; ontology
  # reruns every group.
  [ "$group" = authorization ] && marker=(-m "authorization")
  [ "$group" = domains-pages-ui ] && marker=(-m "knowledge_loop or domains_pages_ui")
  [ "$group" = ontology ] && marker=(-m "knowledge_loop or domains_pages_ui or authorization or ontology")
  [ "$group" = all ] && marker=(-m "knowledge_loop or domains_pages_ui or authorization or ontology")
  local rc=0
  (cd "$DEMO_DIR" && "$PY" -m pytest -c pytest.ini tests ${marker[@]+"${marker[@]}"}) || rc=$?
  if [ "$rc" -eq 5 ]; then
    echo "no tests selected for $group" >&2
  fi
  return "$rc"
}

case "${1:-}" in
  up) shift; cmd_up "$@" ;;
  down) cmd_down ;;
  reset) cmd_reset ;;
  load) cmd_load ;;
  sync) shift; cmd_sync "$@" ;;
  showcase) cmd_showcase ;;
  generate) shift; cmd_generate "$@" ;;
  typed-pages-ui) cmd_typed_pages_ui ;;
  ontology) cmd_ontology ;;
  derive-ontology) shift; cmd_derive_ontology "$@" ;;
  eval) shift; cmd_eval "$@" ;;
  export) shift; cmd_export "$@" ;;
  test) shift; cmd_test "$@" ;;
  *) usage >&2; exit 2 ;;
esac
