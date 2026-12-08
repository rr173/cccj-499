#!/usr/bin/env bash
# Containerized acceptance run: builds the app and stress images and runs
# the full migration scenario with docker compose. The stress container
# exits non-zero unless every acceptance invariant holds.
set -euo pipefail

cd "$(dirname "$0")/../deploy"

set +e
docker compose up --build --abort-on-container-exit --exit-code-from stress
RC=$?
set -e

docker compose down -v
if [ $RC -eq 0 ]; then
  echo "ACCEPTANCE: PASS"
else
  echo "ACCEPTANCE: FAIL"
fi
exit $RC
