#!/bin/sh
# Runs config-init.sh against stand-ins for aws, chown and sleep and temporary
# directories, and checks the configuration it writes, the key it keeps, the
# owner it gives the volume, and what it prints when RustFS refuses its keys.

set -eu

script="$(cd "$(dirname "$0")" && pwd)/config-init.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin" "$work/templates" "$work/conf"
printf '%s\n' server.port=8080 server.authorization=enable server.authorization-url= \
  > "$work/templates/server.properties"
printf '%s\n' hibernate.connection.driver_class=org.h2.Driver \
  hibernate.connection.url=jdbc:h2:file:./etc/db/h2db > "$work/templates/hibernate.properties"
conf="$work/conf"
key="$conf/credential-encryption.key"

# The stand-in reports the bucket as existing once create-bucket has run, and
# refuses the keys while $AWS_STATE/bad-keys exists.
cat > "$work/bin/aws" <<'EOF'
#!/bin/sh
case "$*" in
  *list-buckets*)
    if [ -f "$AWS_STATE/bad-keys" ]; then
      echo 'An error occurred (InvalidAccessKeyId) when calling the ListBuckets operation' >&2
      exit 254
    fi ;;
  *head-bucket*) [ -f "$AWS_STATE/bucket" ] ;;
  *create-bucket*) touch "$AWS_STATE/bucket"; echo create-bucket >> "$AWS_STATE/calls" ;;
esac
EOF
# The stand-in records the ownership change, which needs root to make.
cat > "$work/bin/chown" <<'EOF'
#!/bin/sh
echo "$*" >> "$AWS_STATE/chown"
EOF
# Waits return at once.
printf '#!/bin/sh\n' > "$work/bin/sleep"
chmod +x "$work/bin/aws" "$work/bin/chown" "$work/bin/sleep"
: > "$work/calls"

config_init() {
  PATH="$work/bin:$PATH" AWS_STATE="$work" CONF_DIR="$conf" \
    TEMPLATES_DIR="$work/templates" sh "$script" > "$work/out" 2>&1
}

run() {
  : > "$work/chown"
  if ! config_init; then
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

# setting <file> <key>: the file's values for the key, one per line.
setting() {
  grep "^$2=" "$conf/$1" | cut -d = -f 2-
}

run
expect "creates the bucket" "$(count create-bucket "$work/calls")" = 1
expect "keeps the template's other settings" \
  "$(setting server.properties server.port)" = 8080
expect "keeps a setting whose key starts with an overridden one" \
  "$(count server.authorization-url= "$conf/server.properties")" = 1
expect "turns authorization off, in place of the template's value" \
  "$(setting server.properties server.authorization)" = disable
expect "turns on s3_compatible credentials" \
  "$(setting server.properties server.s3-compatible-storage.enabled)" = true
expect "sets the table storage root" \
  "$(setting server.properties storage-root.tables)" = s3://uc-warehouse
expect "points the server at PostgreSQL, in place of H2" \
  "$(setting hibernate.properties hibernate.connection.url)" = jdbc:postgresql://postgres:5432/ucdb
expect "uses the PostgreSQL driver, in place of H2's" \
  "$(setting hibernate.properties hibernate.connection.driver_class)" = org.postgresql.Driver
expect "connects as the PostgreSQL user" \
  "$(setting hibernate.properties hibernate.connection.username)" = uc_default_user
expect "gives the volume to the server's user" "$(cat "$work/chown")" = "-R 100:101 $conf"
expect "leaves no temporary files" -z "$(find "$conf" -name '*.tmp')"
expect "generates a 32-byte key" "$(base64 -d < "$key" | wc -c | tr -d ' ')" = 32
expect "keeps the key private" -n "$(find "$key" -perm 600)"
first_key="$(cat "$key")"

run
expect "keeps one value per key on a second run" \
  "$(setting server.properties server.s3-compatible-storage.enabled)" = true
expect "keeps the key on a second run" "$(cat "$key")" = "$first_key"
expect "doesn't create the bucket again" "$(count create-bucket "$work/calls")" = 1

: > "$key"
printf 'stale\n' > "$conf/.removed.properties.tmp"
run
expect "regenerates an empty key" "$(base64 -d < "$key" | wc -c | tr -d ' ')" = 32
expect "replaces the empty key with a new one" "$(cat "$key")" != "$first_key"
expect "doesn't put a stale temporary file in place" ! -e "$conf/removed.properties"
expect "removes a stale temporary file" -z "$(find "$conf" -name '*.tmp')"

touch "$work/bad-keys"
status=0
config_init || status=$?
expect "stops when RustFS keeps refusing its keys" "$status" = 1
expect "prints the last attempt's error, once" \
  "$(grep -c -F InvalidAccessKeyId "$work/out" || true)" = 1

[ "$failures" -eq 0 ]
