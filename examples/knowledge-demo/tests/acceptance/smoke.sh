#!/usr/bin/env bash
# Any agent-browser-compatible CLI works; set SMOKE_BROWSER to its command and flags.
# Run against a freshly reset and synced demo: this publishes and creates pages.
# Requires timeout from GNU coreutils. Optional settings:
# SMOKE_OUT: screenshots/results directory (default ./smoke-out).
# SMOKE_TIMEOUT: content timeout in seconds (default 20).
set -euo pipefail

if [[ $# != 1 || ! ${SMOKE_BROWSER:-} =~ [^[:space:]] ]]; then
  echo 'Usage: SMOKE_BROWSER="agent-browser --session smoke" smoke.sh BASE_URL' >&2
  exit 2
fi
SMOKE_TIMEOUT=${SMOKE_TIMEOUT:-20}
if [[ ! $SMOKE_TIMEOUT =~ ^[1-9][0-9]*$ ]]; then
  echo 'SMOKE_TIMEOUT must be a positive integer (seconds).' >&2
  exit 2
fi
base_url=${1%/}
out=${SMOKE_OUT:-./smoke-out}
mkdir -p "$out"
out=$(cd "$out" && pwd)
# Split command/flags without eval or pathname expansion; use a wrapper for quoted args.
read -r -a browser <<< "$SMOKE_BROWSER"
check= reason=
printf '| check | result |\n| --- | --- |\n' | tee "$out/results.md"

browse() {
  timeout "${SMOKE_TIMEOUT}s" "${browser[@]}" "$@"
}

js_string() {
  local value=$1
  value=${value//\\/\\\\}
  value=${value//\"/\\\"}
  value=${value//$'\n'/\\n}
  value=${value//$'\r'/\\r}
  value=${value//$'\t'/\\t}
  printf '"%s"' "$value"
}

on_exit() {
  local status=$?
  if (( status != 0 )) && [[ -n $check ]]; then
    printf 'Check %s failed: %s\n' "$check" "$reason" >&2
    # Preserve the failed screen too, if the browser is still available.
    browse screenshot "$out/$check.png" >&2 || true
    printf '| %s | FAIL: %s |\n' "$check" "${reason//|/\\|}" | tee -a "$out/results.md"
  fi
}
trap on_exit EXIT

visit() {
  reason="Could not open $1"
  browse open "$base_url$1" >&2
}

wait_for() {
  local deadline=$((SECONDS + SMOKE_TIMEOUT)) value
  # Poll content without leaving a long-running CLI wait behind on timeout.
  while (( SECONDS < deadline )); do
    if value=$(browse eval "$1") && [[ $value == true ]]; then
      return 0
    fi
    sleep 0.25
  done
  return 1
}

expect_text() {
  reason="Expected '$1' within ${SMOKE_TIMEOUT}s"
  if [[ $# == 1 ]]; then
    wait_for "document.body.innerText.includes($(js_string "$1"))"
  else
    reason+=" in $2"
    wait_for "Array.from(document.querySelectorAll($(js_string "$2")))
      .some(el => el.textContent.trim() === $(js_string "$1"))"
  fi
}

# agent-browser 0.27.1 clicks do not scroll off-screen targets into view, so scroll first.
scroll_role_text_into_view() {
  local role=$1 name=$2 selector
  case $role in
    link) selector='a[href], [role=link]' ;;
    button) selector='button, [role=button]' ;;
    tab) selector='[role=tab]' ;;
    *) selector="[role=$role]" ;;
  esac
  [[ $(browse eval "(el => el ? (el.scrollIntoView({block: 'center'}), true) : false)(
    Array.from(document.querySelectorAll($(js_string "$selector")))
      .find(el => el.getClientRects().length > 0 && el.textContent.trim() === $(js_string "$name")))") == true ]]
}

click_text() {
  reason="Could not click $2 '$1'"
  if [[ $# == 3 ]]; then
    # A scoped selector avoids clicking Publish on a different row.
    browse scrollintoview "$3" >&2
    browse click "$3" >&2
    return
  fi
  scroll_role_text_into_view "$2" "$1" || {
    reason="No visible $2 '$1' to scroll into view"
    return 1
  }
  if [[ $2 == link ]]; then
    # Version 0.27.1 resolves implicit links by tag rather than ARIA role.
    browse find role link click --name "$1" --exact >&2 ||
      browse find role a click --name "$1" --exact >&2
  else
    browse find role "$2" click --name "$1" --exact >&2
  fi
}

shot() {
  reason="Could not capture screenshot for $check"
  browse screenshot "$out/$check.png" >&2
  printf '| %s | %s |\n' "$check" "${1:-PASS}" | tee -a "$out/results.md"
  check=
}

# Checks follow the plan's order; keep domain counts ahead of page creation.
check=01-domains
visit /domains
expect_text finance
expect_text marketing
shot

check=02-finance
visit /domains/finance
expect_text Assets
expect_text Pages
expect_text sales
shot

check=03-marketing
visit /domains/marketing
expect_text Assets
expect_text customers
shot

check=04-create-page
visit /pages/new
reason='Could not enter the page name'
browse fill 'input[id$="-name"]' 'UI smoke page' >&2
reason='Could not choose the finance domain'
browse find role combobox click --name Domain --exact >&2
# The select popup commits on keyboard or pointer activation, and a synthetic
# item click races the popup's open animation, so pick the option by typeahead:
# "f" highlights finance (its only match) and Enter commits it.
browse press f >&2
browse press Enter >&2
click_text Save button
expect_text Publish 'button'
expect_text Draft '[data-slot=badge]'
reason='Could not discover the saved page ID from its detail URL'
page_url=$(browse get url)
page_id=${page_url##*/}
page_id=${page_id%%[\?#]*}
[[ $page_url == "$base_url"/pages/* && $page_id != new && $page_id =~ ^[a-zA-Z0-9._~%-]+$ ]]
click_text Publish button
expect_text Published '[data-slot=badge]'
shot

check=05-page-search
visit '/search?q=UI%20smoke%20page'
expect_text 'UI smoke page' "li a[href=\"/pages/$page_id\"]"
shot

check=06-table-knowledge
visit /catalog/acme/sales/table/orders
expect_text Knowledge
click_text Knowledge tab
expect_text Pages '[role=tabpanel][data-state=active] h2'
reason='The table Knowledge panel exposed snippets'
wait_for "!document.querySelector('[role=tabpanel][data-state=active]')?.innerText.includes('Snippets')"
shot
