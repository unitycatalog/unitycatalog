#!/usr/bin/env bash
# Explicit-only browser smoke for the typed-page UI demo. Not part of run_demo.sh test all.
# Run after: run_demo.sh up [--auth], run_demo.sh showcase, run_demo.sh typed-pages-ui, and a
# signed-in browser session (the token in the browser's localStorage). Any agent-browser-compatible
# CLI works; set SMOKE_BROWSER to its command and flags.
# It only reads the server: it opens the ontology-demo domain and its class, property and
# relationship pages, filters and reloads the page lists, searches and opens the graph. Authoring (create, edit, the type lock,
# failed-save focus and class-side Add property/relationship) are
# covered by the UI's vitest suite, not by this script.
# Requires timeout from GNU coreutils. Optional settings:
# SMOKE_OUT: screenshots/results directory (default ./typed-pages-ui-out).
# SMOKE_SUFFIX: appended to each screenshot name, e.g. -1440 (default none).
# SMOKE_TIMEOUT: content timeout in seconds (default 20).
set -euo pipefail

if [[ $# != 1 || ! ${SMOKE_BROWSER:-} =~ [^[:space:]] ]]; then
  echo 'Usage: SMOKE_BROWSER="agent-browser --session smoke" typed-pages-ui.sh BASE_URL' >&2
  exit 2
fi
SMOKE_TIMEOUT=${SMOKE_TIMEOUT:-20}
if [[ ! $SMOKE_TIMEOUT =~ ^[1-9][0-9]*$ ]]; then
  echo 'SMOKE_TIMEOUT must be a positive integer (seconds).' >&2
  exit 2
fi
base_url=${1%/}
out=${SMOKE_OUT:-./typed-pages-ui-out}
suffix=${SMOKE_SUFFIX:-}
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
    browse screenshot "$out/$check$suffix.png" >&2 || true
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
  wait_for "document.body.innerText.includes($(js_string "$1"))"
}

# agent-browser 0.27.1 clicks do not scroll off-screen targets into view, so scroll first.
scroll_into_view() {
  local selector=$1 name=$2
  [[ $(browse eval "(el => el ? (el.scrollIntoView({block: 'center'}), true) : false)(
    Array.from(document.querySelectorAll($(js_string "$selector")))
      .find(el => el.getClientRects().length > 0 && el.textContent.trim() === $(js_string "$name")))") == true ]]
}

# Clicks only links named in the ontology-demo domain page or on the pages it opens. agent-browser
# 0.27.1 locates anchors through `find role a` while its `role link` locator matches nothing, so
# the one locator that works is the one used here.
click_link() {
  reason="No visible link '$1' to scroll into view"
  scroll_into_view 'a[href], [role=link]' "$1" || return 1
  browse find role a click --name "$1" --exact >&2
}

# Clicks a named button (the Type chips on the page lists and the domain's Pages tab).
click_button() {
  reason="No visible button '$1' to scroll into view"
  scroll_into_view 'button' "$1" || return 1
  browse find role button click --name "$1" --exact >&2
}

# Opens a native <details> disclosure by its summary text; agent-browser's find locators do not
# see the summary, so the click goes through eval. Polled, because a re-render can detach the
# summary for a moment, and an already-open disclosure is never clicked shut.
open_disclosure() {
  reason="No disclosure '$1' to open"
  wait_for "((el) => {
    if (!el) return false;
    if (!el.parentElement.open) { el.scrollIntoView({block: 'center'}); el.click(); }
    return true;
  })(Array.from(document.querySelectorAll('summary'))
    .find(el => el.getClientRects().length > 0 && el.textContent.trim() === $(js_string "$1")))"
}

# No visible table cell holds the text; used to prove a filter removed rows. Polled, because the
# filtered list refetches after the click.
expect_cell_without_text() {
  reason="A table still holds '$1' after filtering"
  wait_for "Array.from(document.querySelectorAll('tbody td')).every(
    c => !c.textContent.includes($(js_string "$1")))"
}

# One table row's name comes before another's, which pins the Properties table's sort.
expect_row_before() {
  reason="Row '$1' does not come before row '$2'"
  wait_for "((a, b) => {
    const cells = Array.from(document.querySelectorAll('tbody td:first-child'));
    const at = cells.findIndex(c => c.textContent.trim().startsWith(a));
    const bt = cells.findIndex(c => c.textContent.trim().startsWith(b));
    return at >= 0 && bt >= 0 && at < bt;
  })($(js_string "$1"), $(js_string "$2"))"
}

# A text label renders in the graph's SVG (node and edge labels live there, not in body text).
expect_graph_text() {
  reason="Expected the graph text '$1' within ${SMOKE_TIMEOUT}s"
  wait_for "Array.from(document.querySelectorAll('svg text'))
    .some(t => t.textContent.trim() === $(js_string "$1"))"
}

# The graph's accessible Typed links list holds an entry "<from> · <label> · <to>"; every typed
# edge is listed there whether or not its SVG label survives culling.
expect_typed_link() {
  reason="Expected the typed link '$1' within ${SMOKE_TIMEOUT}s"
  wait_for "Array.from(document.querySelectorAll('li'))
    .some(li => li.textContent.trim() === $(js_string "$1"))"
}

shot() {
  reason="Could not capture screenshot for $check"
  browse screenshot "$out/$check$suffix.png" >&2
  printf '| %s | %s |\n' "$check" "${1:-PASS}" | tee -a "$out/results.md"
  check=
}

# Read-only checks: the dedicated domain's Pages tab (the domain opens on Assets), then one
# class, one property and one relationship page, the list and tab filters, search and the graph. Typed page links in the table carry their class
# or their endpoints after the name, so the property and relationship links use the full label;
# that label is itself the check that the class context shows beside the name.
check=domain
visit '/domains/ontology-demo?tab=pages'
expect_text Customer
expect_text 'Placed by'
expect_text 'Customer email · Customer'
reason='The Pages tab does not carry a page count'
[[ $(browse eval "Array.from(document.querySelectorAll('[role=tab]'))
  .some(t => t.textContent.trim().startsWith('Pages ('))") == true ]]
shot

check=class
click_link Customer
reason='Customer page did not open a /pages/ route'
[[ $(browse get url) == "$base_url"/pages/* ]]
expect_text 'A buyer with an account.'
expect_text Party
expect_text 'The email address the customer can be reached at.'
# Mappings, descriptions and the Properties table's sort (mapped rows first, ties by name).
expect_text 'acme_enterprise.sales.customers'
expect_row_before 'Customer email' 'Customer name'
expect_row_before 'Customer name' 'Loyalty tier'
# Incoming and outgoing relationships both show on the class's Relationships table.
expect_text 'Placed by'
expect_text 'Places'
shot

check=property
visit '/domains/ontology-demo?tab=pages'
click_link 'Customer email · Customer'
reason='Customer email page did not open a /pages/ route'
[[ $(browse get url) == "$base_url"/pages/* ]]
expect_text 'Customer email'
expect_text email
expect_text 'The email address the customer can be reached at.'
expect_text 'Applies to'
expect_text 'acme_enterprise.sales.customers'
shot

check=relationship
visit '/domains/ontology-demo?tab=pages'
click_link 'Placed by · Order → Customer'
reason='Placed by page did not open a /pages/ route'
[[ $(browse get url) == "$base_url"/pages/* ]]
expect_text 'Related party'
expect_text 'Customer'
expect_text 'The customer that placed the order.'
expect_text 'Many to one'
open_disclosure Axioms
expect_text 'owl:inverseOf'
shot

# The global Pages list: the class context beside the property name, then the Class type chip,
# which puts pageType in the URL and so survives a reload.
check=pages-type-filter
visit '/pages?state=PUBLISHED'
expect_text 'Customer email · Customer'
click_button Class
reason='The Class chip did not put pageType in the URL'
[[ $(browse get url) == *pageType=CLASS* ]]
expect_text Party
expect_cell_without_text 'Customer email'
browse reload >&2
sleep 1
reason='The Class filter did not survive the reload'
[[ $(browse get url) == *pageType=CLASS* ]]
expect_text Party
expect_cell_without_text 'Customer email'
shot

# The domain's Pages tab: the Property chip filters the table and keeps the class context. The
# row checks need at least one row, so an empty or still-loading table cannot pass them.
check=domain-pages-type
visit '/domains/ontology-demo?tab=pages'
click_button Property
expect_text 'Customer email · Customer'
expect_cell_without_text 'Party'
reason='The Property chip left a non-property row or no rows'
[[ $(browse eval "((cells) => cells.length > 0 && cells.every(c => c.textContent.includes('·')))
  (Array.from(document.querySelectorAll('[role=tabpanel] tbody td:first-child')))") == true ]]
shot

# Search carries the class context on a typed page result.
check=search-d036
visit '/search?q=Customer%20email'
expect_text 'Customer email · Customer'
shot

# The typed graph: class nodes, the typed structure edges (through the accessible Typed links
# list, since "subclass of", "maps to" and "property of" SVG labels are best effort) and all
# three relationship labels of the seeded domain. The labels are guaranteed for the seeded data
# in its real order; on the reverse ID order or denser data a label may be culled (best effort),
# which the run notes record.
check=typed-graph
visit '/domains/ontology-demo/graph'
expect_graph_text Customer
expect_graph_text Order
expect_typed_link 'Customer · subclass of · Party'
expect_typed_link 'Order · maps to · acme_enterprise.sales.orders'
expect_typed_link 'Customer name · property of · Customer'
expect_typed_link 'Order total · property of · Order'
expect_graph_text 'Places'
expect_graph_text 'Placed by'
expect_graph_text 'Related party'
shot
