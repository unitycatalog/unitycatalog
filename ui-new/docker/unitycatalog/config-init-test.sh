#!/bin/sh
# Runs config-init.sh against stand-ins for aws and chown and temporary
# directories, three times, and checks the configuration it writes, the key it
# keeps, and the owner it gives the volume.

set -eu

script="$(cd "$(dirname "$0")" && pwd)/config-init.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin" "$work/templates" "$work/conf"
printf 'server.port=8080\n' > "$work/templates/server.properties"
printf 'hibernate.connection.url=jdbc:h2:file:./etc/db/h2db\n' > "$work/templates/hibernate.properties"
conf="$work/conf"
key="$conf/credential-encryption.key"

# The stand-in reports the bucket as existing once create-bucket has run.
cat > "$work/bin/aws" <<'EOF'
#!/bin/sh
case "$*" in
  *head-bucket*) [ -f "$AWS_STATE/bucket" ] ;;
  *create-bucket*) touch "$AWS_STATE/bucket"; echo create-bucket >> "$AWS_STATE/calls" ;;
esac
EOF
# The stand-in records the ownership change, which needs root to make.
cat > "$work/bin/chown" <<'EOF'
#!/bin/sh
echo "$*" >> "$AWS_STATE/chown"
EOF
chmod +x "$work/bin/aws" "$work/bin/chown"
: > "$work/calls"

run() {
  : > "$work/chown"
  if ! PATH="$work/bin:$PATH" AWS_STATE="$work" CONF_DIR="$conf" \
    TEMPLATES_DIR="$work/templates" sh "$script" > "$work/out" 2>&1; then
    echo "FAIL config-init exited non-zero:"
    sed 's/^/     /' "$work/out"
    exit 1
  fi
}

failures=0

# expect <description> <test arguments>
expect() {
  description=$1
  shift
  if [ "$@" ]; then
    echo "ok   $description"
  else
    echo "FAIL $description"
    failures=$((failures + 1))
  fi
}

count() {
  grep -c -x -F "$1" "$2" || true
}

last_url() {
  grep '^hibernate.connection.url=' "$conf/hibernate.properties" | tail -n 1
}

server_override() {
  count "$1" "$conf/server.properties"
}

hibernate_override() {
  count "$1" "$conf/hibernate.properties"
}

run
expect "creates the bucket" "$(count create-bucket "$work/calls")" = 1
expect "keeps the template's settings" "$(count server.port=8080 "$conf/server.properties")" = 1
expect "turns authorization off" "$(server_override server.authorization=disable)" = 1
expect "turns on s3_compatible credentials" \
  "$(server_override server.s3-compatible-storage.enabled=true)" = 1
expect "sets the table storage root" \
  "$(server_override storage-root.tables=s3://uc-warehouse)" = 1
expect "points the server at PostgreSQL" \
  "$(last_url)" = hibernate.connection.url=jdbc:postgresql://postgres:5432/ucdb
expect "uses the PostgreSQL driver" \
  "$(hibernate_override hibernate.connection.driver_class=org.postgresql.Driver)" = 1
expect "connects as the PostgreSQL user" \
  "$(hibernate_override hibernate.connection.username=uc_default_user)" = 1
expect "gives the volume to the server's user" "$(cat "$work/chown")" = "-R 100:101 $conf"
expect "leaves no temporary files" -z "$(find "$conf" -name '*.tmp')"
expect "generates a 32-byte key" "$(base64 -d < "$key" | wc -c | tr -d ' ')" = 32
expect "keeps the key private" -n "$(find "$key" -perm 600)"
first_key="$(cat "$key")"

run
expect "appends the overrides once on a second run" \
  "$(server_override server.s3-compatible-storage.enabled=true)" = 1
expect "keeps the key on a second run" "$(cat "$key")" = "$first_key"
expect "doesn't create the bucket again" "$(count create-bucket "$work/calls")" = 1

: > "$key"
printf 'stale\n' > "$conf/.removed.properties.tmp"
run
expect "regenerates an empty key" "$(base64 -d < "$key" | wc -c | tr -d ' ')" = 32
expect "replaces the empty key with a new one" "$(cat "$key")" != "$first_key"
expect "doesn't put a stale temporary file in place" ! -e "$conf/removed.properties"
expect "removes a stale temporary file" -z "$(find "$conf" -name '*.tmp')"

[ "$failures" -eq 0 ]
