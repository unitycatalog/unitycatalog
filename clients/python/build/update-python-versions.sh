#!/bin/bash

# Script for updating the Python version in pyproject.toml to keep it
# synchronized with version.sbt
#
# Usage: update-python-versions.sh [--include-ai | --print-version]
#   (no option)      update the Python client version only (used by Python client generation)
#   --include-ai     also update all AI package versions, integration bounds and lock entries,
#                    including the `unitycatalog-client` requirement in ai/core/pyproject.toml and
#                    the `unitycatalog-client` entry in each AI uv.lock;
#                    used by ai/build/build-release.sh and the AI version sync CI check, and
#                    the one command to run when bumping versions for a release
#   --print-version  print the Python version derived from version.sbt and exit without writing

set -e

read_sbt_version() {
  local version_sbt_path="$1"
  local version
  version=$(cut -d '"' -f2 "$version_sbt_path")
  if [[ -n "$version" ]]; then
    echo "$version"
  else
    echo "Error: Could not find version in $version_sbt_path" >&2
    exit 1
  fi
}

convert_version_for_python() {
  local sbt_version="$1"
  if [[ $sbt_version == *-SNAPSHOT ]]; then
    echo "${sbt_version%-SNAPSHOT}.dev0"
  else
    echo "$sbt_version"
  fi
}

update_version_in_pyproject() {
  local file_path="$1"
  local python_version="$2"
  if [[ -f "$file_path" ]]; then
    local temp_file
    temp_file="$(mktemp "$file_path.XXXXXX")"
    trap 'rm -f "$temp_file"' EXIT
    while IFS= read -r line; do
      if [[ $line =~ ^version[[:space:]]*= ]]; then
        echo "version = \"$python_version\"" >> "$temp_file"
      else
        echo "$line" >> "$temp_file"
      fi
    done < "$file_path"
    # Copy the content over the file to keep its permissions.
    cat "$temp_file" > "$file_path"
    rm -f "$temp_file"
    echo "Updated version in $file_path to $python_version"
  else
    echo "Error: File not found: $file_path" >&2
    exit 1
  fi
}

include_ai=false
print_version=false
case "${1:-}" in
  "") ;;
  --include-ai) include_ai=true ;;
  --print-version) print_version=true ;;
  *)
    echo "Usage: $0 [--include-ai | --print-version]" >&2
    exit 1
    ;;
esac

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version_sbt_path="$script_dir/../../../version.sbt"

if [[ ! -f "$version_sbt_path" ]]; then
  echo "Error: version.sbt file not found at $version_sbt_path" >&2
  exit 1
fi

sbt_version="$(read_sbt_version "$version_sbt_path")"
python_version="$(convert_version_for_python "$sbt_version")"

if [[ "$print_version" == true ]]; then
  echo "$python_version"
  exit 0
fi

echo "SBT version: $sbt_version"
echo "Python version: $python_version"

if [[ "$include_ai" == true ]]; then
  python3 "$script_dir/update-ai-versions.py" "$python_version"
fi
update_version_in_pyproject "$script_dir/pyproject.toml" "$python_version"
