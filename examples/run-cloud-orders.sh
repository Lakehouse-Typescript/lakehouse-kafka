#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
workspace=${WORKSPACE:-$(cd "$here/../.." && pwd)}
app=$(mktemp -d)
trap 'rm -rf "$app"' EXIT

for repo in cloudevents-typescript kafka-platform iceberg-typescript 'delta typescript' duckdb-typescript lakehouse-kafka; do
  (cd "$workspace/$repo" && npm pack --silent --pack-destination "$app")
done
cp "$here/cloud-orders.mjs" "$here/check-cloud-orders.py" "$app"
cd "$app"
printf '%s\n' '{"private":true,"type":"module"}' > package.json
npm install --ignore-scripts --no-audit --no-fund --prefer-offline ./*.tgz
node cloud-orders.mjs
