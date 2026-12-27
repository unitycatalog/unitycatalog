#!/bin/bash

# Get the directory of the script
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"

# Change to the root directory of the project
cd "${SCRIPT_DIR}/../.." || exit 1

# Generate the client library
# server/package refreshes the server JAR that bin/start-uc-server reuses, so the fixture launches a
# server that reads UC_SERVER_CONFIGURATION_FOLDER. cli/package builds the CLI jar that bin/uc runs,
# so the first bin/uc call in the tests does not start an sbt build while the server runs.
build/sbt pythonClient/generate server/package cli/package || exit 1

# Build the sample database the tests read, which bin/start-uc-server would otherwise build while
# the tests wait for the server
if [ ! -f etc/db/h2db.mv.db ]; then
  build/sbt buildSampleDatabase || exit 1
fi

# Sync all pinned test dependencies from the lock file
cd "${SCRIPT_DIR}"
uv sync --frozen

# Install the generated library into the uv-managed venv (skip dep resolution since
# all transitive deps are already pinned in uv.lock)
uv pip install --no-deps "${SCRIPT_DIR}/target/"

# Run the tests from the repo root so that bin/start-uc-server is resolved correctly
cd "${SCRIPT_DIR}/../.."
uv run --project "${SCRIPT_DIR}" pytest "${SCRIPT_DIR}/tests"
