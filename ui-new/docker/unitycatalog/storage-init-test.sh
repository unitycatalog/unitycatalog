#!/bin/sh
# Runs storage-init.sh against a stand-in bin/uc for each answer the CLI can
# give, and checks which writes it makes, with which arguments, and how it exits.
# The stand-in takes only the options the real CLI lists for each command.

set -eu

script="$(cd "$(dirname "$0")" && pwd)/storage-init.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin" "$work/cli"

# The CLI's option table, CliUtils.cliOptions, and the option names in
# CliParams, with whitespace removed.
cli="$(cd "$(dirname "$0")/../../.." && pwd)/examples/cli/src/main/java/io/unitycatalog/cli/utils"
table="$(tr -d ' \n' < "$cli/CliUtils.java")"
params="$(tr -d ' \n' < "$cli/CliParams.java")"
common="$(printf '%s' "$table" | sed -n 's/.*commonOptions=Arrays\.asList(\([^)]*\));.*/\1/p')"

# option_names <CliParams constants, comma-separated>: one option name per line.
option_names() {
  for param in $(printf '%s' "$1" | sed 's/CliParams\.//g; s/,/ /g'); do
    printf '%s' "$params" | grep -o "[{,]$param(\"[^\"]*\"" | cut -d '"' -f 2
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
  if [ -z "$lists" ] || [ -z "$common" ]; then
    echo "FAIL could not read bin/uc $1 $2 from CliUtils.cliOptions"
    exit 1
  fi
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
  list) ;;
  get)
    case "$STUB_MODE" in
      exists | exists-write-help) echo "$json" ;;
      error) echo '503 - {"error_code":"UNAVAILABLE"}'; exit 1 ;;
      get-help) echo "$help" ;;
      *) echo '404 - {"error_code":"NOT_FOUND"}'; exit 1 ;;
    esac ;;
  *)
    case "$STUB_MODE" in
      write-help | exists-write-help) echo "$help" ;;
      write-error) echo '400 - {"error_code":"INVALID_ARGUMENT"}'; exit 1 ;;
      location-write-help) if [ "$entity" = external_location ]; then echo "$help"; else echo "$json"; fi ;;
      *) echo "$json" ;;
    esac ;;
esac
EOF
chmod +x "$work/bin/uc"

failures=0

# check <mode> <expected exit status> <expected writes, as "entity operation,">
check() {
  : > "$work/calls"
  status=0
  (cd "$work" && STUB_MODE=$1 STUB_CALLS="$work/calls" sh "$script" > "$work/out" 2>&1) || status=$?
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

check exists 0 "credential update,external_location update,"
check missing 0 "credential create,external_location create,"
passed "the credential names RustFS's endpoint" \
  "credential create --name rustfs --s3_endpoint http://rustfs:9000"
passed "the location covers the bucket with the credential" \
  "external_location create --name rustfs_warehouse --url s3://uc-warehouse --credential_name rustfs"
check error 1 ""
check get-help 1 ""
check write-help 1 "credential create,"
check exists-write-help 1 "credential update,"
check write-error 1 "credential create,"
check location-write-help 1 "credential create,external_location create,"

# As if the CLI no longer took --s3_endpoint: it prints help for the write.
cp -R "$work/cli" "$work/renamed"
for command in credential-create credential-update; do
  grep -v -x s3_endpoint "$work/cli/$command.takes" > "$work/renamed/$command.takes"
done
CLI_OPTIONS="$work/renamed"
check renamed-option 1 "credential create,"
CLI_OPTIONS="$work/cli"

[ "$failures" -eq 0 ]
