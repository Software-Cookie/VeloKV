#!/usr/bin/env bash
# Formats, builds and tests everything, then checks method comments.
# Exits non-zero if any step fails, so it is safe to chain with "&& git commit".
set -uo pipefail
cd "$(dirname "$0")/.."
mkdir -p build
if [[ "${OS:-}" == "Windows_NT" ]]; then GRADLE=./gradlew.bat; else GRADLE=./gradlew; fi
"$GRADLE" spotlessApply build --console=plain -q "$@" > build/last-build.log 2>&1
code=$?
grep -v "^$" build/last-build.log | head -40
python scripts/test-summary.py
python scripts/check-method-comments.py | tail -1 || code=1
python scripts/check-method-comments.py > /dev/null || code=1
echo "verify exit code: $code"
exit $code
