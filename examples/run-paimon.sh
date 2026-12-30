#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
workspace=${WORKSPACE:-$(cd "$here/../.." && pwd)}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

for repo in paimon-typescript lakehouse-kafka kafka-platform; do
  (
    cd "$workspace/$repo"
    npm run build
    npm pack --ignore-scripts --silent --pack-destination "$tmp"
  )
done
cp "$here/paimon.mjs" "$tmp"
cd "$tmp"
printf '%s\n' '{"private":true,"type":"module"}' > package.json
npm install --ignore-scripts --no-audit --no-fund ./*.tgz 'kafkajs@>=2.2.4'
node paimon.mjs
