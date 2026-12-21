#!/usr/bin/env bash
set -euo pipefail

destination=${1:?Pass a fixture directory}
version=3.9.1
archive="kafka_2.13-${version}.tgz"
checksum=1ea204ba73411737a275429ca976d440f007ff0957b90b19be41dc5a4bae52617267769be9f0b5791714d0b3c4c760605bd426faea39edd90763585523fa2cfe
mkdir -p "$destination"
curl -fsSL --retry 3 -o "$destination/$archive" \
  "https://archive.apache.org/dist/kafka/$version/$archive"
printf '%s  %s\n' "$checksum" "$destination/$archive" | sha512sum --check
tar -xzf "$destination/$archive" -C "$destination"
rm "$destination/$archive"
