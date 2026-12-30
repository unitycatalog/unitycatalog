#!/bin/sh
# Runs storage-init.sh against a stand-in bin/uc for each answer the CLI can
# give, and checks which writes it makes, with which arguments, and how it exits.
# The stand-in takes only the options the real CLI lists for each command.

set -eu

script="$(cd "$(dirname "$0")" && pwd)/storage-init.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin" "$work/cli"
# The script's settings keep their defaults unless a check sets them.
unset UC_SERVER RUSTFS_ENDPOINT RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY

# The CLI's option table, CliUtils.cliOptions, and the option names in
# CliParams, with whitespace removed.
cli=examples/cli/src/main/java/io/unitycatalog/cli/utils
root="$(cd "$(dirname "$0")/../../.." && pwd)"
table="$(tr -d ' \n' < "$root/$cli/CliUtils.java")"
params="$(tr -d ' \n' < "$root/$cli/CliParams.java")"

# unreadable <file> <what>: stops the test, naming the CLI source it could not
# parse, as after a change to how that file declares its options.
unreadable() {
  echo "FAIL storage-init-test.sh could not read $2 from $cli/$1; update its parser to match" >&2
  exit 1
}

common="$(printf '%s' "$table" | sed -n 's/.*commonOptions=Arrays\.asList(\([^)]*\));.*/\1/p')"
[ -n "$common" ] || unreadable CliUtils.java commonOptions

# option_names <CliParams constants, comma-separated>: one option name per line.
option_names() {
  for param in $(printf '%s' "$1" | sed 's/CliParams\.//g; s/,/ /g'); do
    name="$(printf '%s' "$params" | grep -o "[{,]$param(\"[^\"]*\"" | cut -d '"' -f 2)"
    [ -n "$name" ] || unreadable CliParams.java "the option name of CliParams.$param"
    echo "$name"
  done
}

# constant <entity or operation>: the CliUtils constant whose value it is, as
# the CLI looks commands up by value.
constant() {
  printf '%s' "$table" | grep -o "String[A-Z_]*=\"$1\";" | sed 's/^String//; s/=.*//'
}

# options <entity> <operation>: writes the options the command requires, and all
# it takes, to $work/cli.
options() {
  lists="$(printf '%s' "$table" \
    | sed -n "s/.*put($(constant "$1"),newHashMap<String,CliOptions>(){{\([^}]*\)}}.*/\1/p" \
    | sed -n "s/.*put($(constant "$2"),newCliOptions(List\.of(\([^)]*\)),List\.of(\([^)]*\))));.*/\1;\2/p")"
  [ -n "$lists" ] || unreadable CliUtils.java "the options of bin/uc $1 $2 in cliOptions"
  option_names "${lists%%;*}" > "$work/cli/$1-$2.required"
  {
    option_names "${lists%%;*}"
    option_names "${lists#*;}"
    option_names "$common"
  } > "$work/cli/$1-$2.takes"
}

options catalog list
for entity in credential external_location; do
  for operation in get create update; do
    options "$entity" "$operation"
  done
done
CLI_OPTIONS="$work/cli"
export CLI_OPTIONS

# The stand-in answers per STUB_MODE and records each write's arguments in
# STUB_CALLS. Like the real CLI, it exits 0 when it rejects its arguments,
# printing help: for an option the command doesn't take, or without one it
# requires. It also refuses an option without its leading --, which the CLI
# would silently ignore.
cat > "$work/bin/uc" <<'EOF'
#!/bin/sh
help="Error occurred while parsing the command.
Usage: bin/uc <entity> <operation> [options]"
case "$2" in get | list) ;; *) echo "$*" >> "$STUB_CALLS" ;; esac
entity=$1
operation=$2
shift 2
name=
given=" "
while [ $# -gt 0 ]; do
  if [ $# -lt 2 ] || [ "${1#--}" = "$1" ] \
    || ! grep -q -x -F -e "${1#--}" "$CLI_OPTIONS/$entity-$operation.takes"; then
    echo "$help"
    exit 0
  fi
  if [ "$1" = --name ]; then name=$2; fi
  given="$given${1#--} "
  shift 2
done
while read -r option; do
  case "$given" in *" $option "*) ;; *) echo "$help"; exit 0 ;; esac
done < "$CLI_OPTIONS/$entity-$operation.required"
json="{\"name\":\"$name\",\"id\":\"1\"}"
case "$operation" in
  list)
    if [ "$STUB_MODE" = unreachable ]; then
      echo 'Error: Cannot connect to http://unitycatalog:8080. Is the server running?' >&2
      exit 1
    fi ;;
  get)
    case "$STUB_MODE" in
      exists | exists-write-help) echo "$json" ;;
      credential-exists)
        if [ "$entity" = credential ]; then echo "$json"; else echo 'Error: Not found (NOT_FOUND)' >&2; exit 1; fi ;;
      error) echo 'Error: Unavailable (UNAVAILABLE)' >&2; exit 1 ;;
      get-help) echo "$help" ;;
      *) echo 'Error: Not found (NOT_FOUND)' >&2; exit 1 ;;
    esac ;;
  *)
    case "$STUB_MODE" in
      write-help | exists-write-help) echo "$help" ;;
      write-error) echo 'Error: Invalid argument (INVALID_ARGUMENT)' >&2; exit 1 ;;
      location-write-help) if [ "$entity" = external_location ]; then echo "$help"; else echo "$json"; fi ;;
      *) echo "$json" ;;
    esac ;;
esac
EOF
# Waits return at once.
printf '#!/bin/sh\n' > "$work/bin/sleep"
chmod +x "$work/bin/uc" "$work/bin/sleep"

failures=0

# check <mode> <expected exit status> <expected writes, as "entity operation,">
check() {
  : > "$work/calls"
  status=0
  (cd "$work" && PATH="$work/bin:$PATH" STUB_MODE=$1 STUB_CALLS="$work/calls" \
    sh "$script" > "$work/out" 2>&1) || status=$?
  writes="$(cut -d ' ' -f 1,2 < "$work/calls" | tr '\n' ',')"
  if [ "$status" = "$2" ] && [ "$writes" = "$3" ]; then
    echo "ok   $1"
  else
    echo "FAIL $1: exit $status, writes [$writes]; want exit $2, writes [$3]"
    sed 's/^/     /' "$work/out"
    failures=$((failures + 1))
  fi
}

# passed <description> <arguments one write of the last check must contain>
passed() {
  if grep -q -F -e "$2" "$work/calls"; then
    echo "ok   $1"
  else
    echo "FAIL $1: no write had [$2]; writes were:"
    sed 's/^/     /' "$work/calls"
    failures=$((failures + 1))
  fi
}

# printed <description> <text the last check's output must contain>
printed() {
  if grep -q -F -e "$2" "$work/out"; then
    echo "ok   $1"
  else
    echo "FAIL $1: the output was:"
    sed 's/^/     /' "$work/out"
    failures=$((failures + 1))
  fi
}

role=arn:aws:iam::000000000000:role/unity-catalog

check missing 0 "credential create,external_location create,"
passed "the credential holds the default keys and the role" \
  "credential create --name rustfs --s3_access_key_id rustfsadmin --s3_secret_access_key rustfsadmin --s3_role_arn $role"
passed "the location covers the bucket on RustFS's endpoint, path-style, with the credential" \
  "external_location create --name rustfs_warehouse --url s3://uc-warehouse --credential_name rustfs --endpoint http://rustfs:9000 --path_style_access true"

# The update is what re-encrypts the credential with the current key, so it
# sends every field again.
RUSTFS_ACCESS_KEY=ak
RUSTFS_SECRET_KEY=sk
export RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY
check exists 0 "credential update,external_location update,"
passed "the update sends every credential field, with the configured keys" \
  "credential update --name rustfs --s3_access_key_id ak --s3_secret_access_key sk --s3_role_arn $role"
passed "the update keeps the location's bucket, endpoint, path style and credential" \
  "external_location update --name rustfs_warehouse --url s3://uc-warehouse --credential_name rustfs --endpoint http://rustfs:9000 --path_style_access true"
unset RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY

# A first start that stopped after registering the credential.
check credential-exists 0 "credential update,external_location create,"
check unreachable 1 ""
printed "a timeout prints the last attempt's error" "Cannot connect to http://unitycatalog:8080"
check error 1 ""
check get-help 1 ""
check write-help 1 "credential create,"
check exists-write-help 1 "credential update,"
check write-error 1 "credential create,"
check location-write-help 1 "credential create,external_location create,"

# As if the CLI no longer took --endpoint: it prints help for the location write.
cp -R "$work/cli" "$work/renamed"
for command in external_location-create external_location-update; do
  grep -v -x endpoint "$work/cli/$command.takes" > "$work/renamed/$command.takes"
done
CLI_OPTIONS="$work/renamed"
check renamed-option 1 "credential create,external_location create,"
CLI_OPTIONS="$work/cli"

[ "$failures" -eq 0 ]
