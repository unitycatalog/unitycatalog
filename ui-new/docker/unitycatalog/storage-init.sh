#!/bin/sh
# Registers RustFS's keys with Unity Catalog as an s3_compatible_access_key
# storage credential, and the bucket as an external location on RustFS's
# endpoint, so the server reaches the bucket there and vends short-lived,
# path-scoped sessions for it. Runs on
# every start: an existing credential or location is updated to the current
# settings, which also re-encrypts the credential with the current key.

set -eu

server="${UC_SERVER:-http://unitycatalog:8080}"
endpoint="${RUSTFS_ENDPOINT:-http://rustfs:9000}"
# The bucket config-init creates. It is fixed: the server refuses to move an
# external location in use to another bucket.
bucket=uc-warehouse
credential=rustfs
location=rustfs_warehouse

log() {
  echo "[storage-init] $*"
}

uc() {
  ./bin/uc "$@" --server "$server" --output json
}

# The CLI exits 0 when it rejects its arguments, printing help instead of JSON,
# so a call succeeded only if its JSON output names the entity.
names() {
  printf '%s\n' "$2" | grep -q "[{,]\"name\":\"$1\"[,}]"
}

fail() {
  log "$1" >&2
  printf '%s\n' "$2" | grep -v '^[[:space:]]*at ' >&2
  exit 1
}

# Compose starts this once the server is healthy, but `docker compose restart`
# restarts every service at once. A CLI that can't start fails here too, so a
# timeout prints the last attempt's output.
log "waiting for Unity Catalog at $server"
attempt=0
until output="$(uc catalog list 2>&1)"; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 60 ]; then
    fail "Unity Catalog did not become ready in time; the last attempt printed:" "$output"
  fi
  sleep 2
done

# Creates the entity when the server reports it missing and updates it when it
# exists. Any other answer stops the script with the CLI's output.
register() {
  entity=$1
  name=$2
  shift 2
  if output="$(uc "$entity" get --name "$name" 2>&1)" && names "$name" "$output"; then
    action=update
    log "updating $entity $name"
  elif printf '%s\n' "$output" | grep -q '"error_code":"NOT_FOUND"'; then
    action=create
    log "creating $entity $name"
  else
    fail "could not look up $entity $name:" "$output"
  fi
  if ! output="$(uc "$entity" "$action" --name "$name" "$@" 2>&1)" || ! names "$name" "$output"; then
    fail "could not $action $entity $name:" "$output"
  fi
}

# The server calls STS at the location's endpoint. RustFS ignores the role: its
# STS issues sessions with the key's own permissions, narrowed by the session
# policy the server sends.
register credential "$credential" \
  --s3_access_key_id "${RUSTFS_ACCESS_KEY:-rustfsadmin}" \
  --s3_secret_access_key "${RUSTFS_SECRET_KEY:-rustfsadmin}" \
  --s3_role_arn arn:aws:iam::000000000000:role/unity-catalog

# Path-style, since a virtual-hosted bucket address such as uc-warehouse.rustfs
# doesn't resolve on the Compose network.
register external_location "$location" \
  --url "s3://$bucket" \
  --credential_name "$credential" \
  --endpoint "$endpoint" \
  --path_style_access true
