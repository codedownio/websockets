#!/usr/bin/env bash
set -o errexit -o pipefail

# Note that this script will be executed from the project root.
echo "Building websockets server..."
cabal build websockets-autobahn -f Example
SERVER="$(cabal list-bin websockets-autobahn -f Example)"

echo "Launching websockets server in background..."
"$SERVER" & WEBSOCKETS_AUTOBAHN_PID="$!"
trap 'kill "$WEBSOCKETS_AUTOBAHN_PID"' EXIT

for _ in $(seq 30); do
    (exec 3<>/dev/tcp/127.0.0.1/9001) 2>/dev/null && break
    sleep 1
done

echo "Running autobahn testsuite..."
rm -rf reports
for group in $(python3 tests/autobahn/split-spec.py \
        tests/autobahn/fuzzingclient.json reports/specs /reports); do
    timeout 15m docker run --rm --network host --user "$(id -u):$(id -g)" \
        -v "$PWD/reports:/reports" \
        crossbario/autobahn-testsuite \
        wstest --mode fuzzingclient --spec "/reports/specs/$group.json"
done

echo "Producing report..."
python3 tests/autobahn/mini-report.py reports/*/index.json
