#!/usr/bin/env bash
#
# Fails when HEAD edits, deletes or renames a schema migration step (SQL or Java), a shared Java
# migration helper (DropRangeCheckMigration, UniqueKeyMigration, ObjectNameKeys), or a
# step's effect file or unique-key declaration that exists on <base-ref>. Databases already ran
# those steps, and the effect files tell --upgrade-schema what they did, so a change to the schema
# must be a new step.
# Fails when a new step's version (SQL or Java) is not above every step of its track on
# <base-ref>: databases already past it would never run it (Flyway refuses such a step). Unity
# Catalog's steps and OpenSharing's are numbered on their own, each with its own schema history.
# A Java step of the OpenSharing track is named V<n>__opensharing_<description>.java; any other
# Java step belongs to the Unity Catalog track.
# Also fails on any new step when <base-branch> is a release branch (branch-*): the step's number
# could clash with a different step on main, and the next upgrade would break.
#
# A shared helper is frozen only once a step of a release (a v* tag, release candidates included)
# uses it: only then can a database have run it. Until then it may change like any unreleased code;
# a deployment of an unreleased main gets no such promise. Without release tags every helper counts
# as released, so a checkout without tags can't loosen the check.
#
# Usage: dev/check-migration-steps.sh <base-ref> [<base-branch>]
# Needs the history back to the merge base of <base-ref> and HEAD (CI passes HEAD^1, the merge
# commit's first parent, so fetch-depth: 2 is enough), and the release tags. CI passes the pull
# request's base branch name as <base-branch>.

set -euo pipefail
# The paths below are relative to the repository root.
cd "$(git rev-parse --show-toplevel)"

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: $0 <base-ref> [<base-branch>]" >&2
  exit 2
fi
base_branch=${2:-}

steps_dir=server/src/main/resources/db/migration
effects_dir=server/src/main/resources/schema-effects
os_steps_dir=server/src/main/resources/db/migration-opensharing
os_effects_dir=server/src/main/resources/schema-effects-opensharing
java_steps_dir=server/src/main/java/io/unitycatalog/server/migrate
java_step_glob="$java_steps_dir/V*.java"
os_java_step_glob="$java_steps_dir/V*__opensharing_*.java"
# A SQL step's declaration of the unique keys it adds, a file per step: merged ones can't change.
unique_keys_dirs=(
  server/src/main/resources/db/unique-keys server/src/main/resources/db/unique-keys-opensharing)
# The helpers whose generated SQL or lower-casing is part of the steps that use them.
java_helpers=(
  "$java_steps_dir/DropRangeCheckMigration.java" "$java_steps_dir/UniqueKeyMigration.java"
  "$java_steps_dir/ObjectNameKeys.java")

if ! merge_base=$(git merge-base "$1" HEAD); then
  echo "No merge base between $1 and HEAD; fetch more history." >&2
  exit 2
fi

# The helpers that a released step names.
release_tags=$(git tag -l 'v[0-9]*')
if [[ -z "$release_tags" ]]; then
  echo "No release tags (v*) to tell released helpers from new ones; every helper counts as released." >&2
fi
released_helpers=()
for helper in "${java_helpers[@]}"; do
  released=${release_tags:+no}
  for tag in $release_tags; do
    # 0 is a match, 1 none; anything else (such as a tag whose commit wasn't fetched) is an error.
    status=0
    git grep -qw "$(basename "$helper" .java)" "$tag" -- "$java_step_glob" || status=$?
    if [[ $status -eq 0 ]]; then
      released=yes
      break
    elif [[ $status -ne 1 ]]; then
      echo "Can't read the steps of release tag $tag; fetch it." >&2
      exit 2
    fi
  done
  if [[ "$released" != no ]]; then
    released_helpers+=("$helper")
  fi
done

changed=$(git diff --diff-filter=MDRT --name-status "$merge_base" HEAD -- \
  "$steps_dir" "$effects_dir" "$os_steps_dir" "$os_effects_dir" "$java_step_glob" \
  "${unique_keys_dirs[@]}" ${released_helpers[@]+"${released_helpers[@]}"})
if [[ -n "$changed" ]]; then
  echo "These merged migration steps, helpers, or effect files changed since $1:" >&2
  echo "$changed" >&2
  echo "Merged steps can't change; add a new step instead." >&2
  exit 1
fi
echo "No merged migration step, helper, or effect file changed since $1."

# A release branch takes no new steps at all, so say that before checking their numbers.
added=$(git diff --diff-filter=A --name-only "$merge_base" HEAD -- \
  "$steps_dir" "$effects_dir" "$os_steps_dir" "$os_effects_dir" "$java_step_glob")
if [[ -n "$added" && "$base_branch" == branch-* ]]; then
  echo "These migration steps are new on the release branch $base_branch:" >&2
  echo "$added" >&2
  echo "Release branches take no new steps; add the step on main." >&2
  exit 1
fi

# The version of a step file name V<version>__<description>.(sql|java) or effect file V<version>.txt.
version_of_step() { basename "$1" | sed -n 's/^V\([0-9]*\)__.*/\1/p'; }
version_of_effect() { basename "$1" | sed -n 's/^V\([0-9]*\)\.txt$/\1/p'; }

# Highest step version on <base-ref> across a track's SQL steps, Java steps and effect files.
# Arguments: <base-ref> <steps dir> <effects dir> [<Java step glob> [<Java step glob to leave out>]]
highest_on_base() {
  {
    git ls-tree -r --name-only "$1" -- "$2/" \
      | while read -r f; do version_of_step "$f"; done
    if [[ -n "${4:-}" ]]; then
      # git ls-tree takes no globs, so filter the Java step files here.
      git ls-tree -r --name-only "$1" -- "$java_steps_dir/" \
        | while read -r f; do
            # shellcheck disable=SC2053
            if [[ "$f" == $4 && ( -z "${5:-}" || "$f" != $5 ) ]]; then version_of_step "$f"; fi
          done
    fi
    git ls-tree -r --name-only "$1" -- "$3/" \
      | while read -r f; do version_of_effect "$f"; done
  } | awk '/^[0-9]+$/ { print $1 + 0 }' | sort -n | tail -n 1
}

# Fails unless each step a track adds is above the track's steps on <base-ref>.
# Arguments: <steps dir> <effects dir> [<Java step glob> [<Java step glob to leave out>]]
check_new_versions() {
  local highest added_steps step version
  highest=$(highest_on_base "$base_ref" "$@")
  added_steps=$(git diff --diff-filter=A --name-only "$merge_base" HEAD -- "$1" ${3:+"$3"} \
    ${4:+":(exclude)$4"})
  for step in $added_steps; do
    version=$(version_of_step "$step")
    if [[ ! "$version" =~ ^[0-9]+$ ]]; then
      echo "The new step $step has a version that is not a whole number." >&2
      echo "Name it V<number>__<description>.sql or V<number>__<description>.java." >&2
      exit 1
    fi
    # 10# keeps bash from reading a leading zero (V08) as octal.
    version=$((10#$version))
    if [[ -n "$highest" && "$version" -le "$highest" ]]; then
      echo "The new step $step is not above step $highest, the highest of its track on $base_ref." >&2
      echo "Renumber it above every merged step of its track." >&2
      exit 1
    fi
  done
}

base_ref=$1
check_new_versions "$steps_dir" "$effects_dir" "$java_step_glob" "$os_java_step_glob"
check_new_versions "$os_steps_dir" "$os_effects_dir" "$os_java_step_glob"
