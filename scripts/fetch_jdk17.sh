#!/usr/bin/env bash
# Download Temurin 17 into .tools/jdk-17 (project-local Java for Spark 3.5; see DECISIONS D-007).
# Idempotent: does nothing if .tools/jdk-17 already holds a JDK.
set -euo pipefail

cd "$(dirname "$0")/.."
dest=.tools/jdk-17

if [[ -x "$dest/bin/java" ]]; then
    echo "JDK 17 already present at $dest"
    exit 0
fi

case "$(uname -s)" in
    Linux) os=linux ;;
    Darwin) os=mac ;;
    *) echo "Unsupported OS $(uname -s): install Temurin 17 and set JAVA_HOME" >&2; exit 1 ;;
esac
case "$(uname -m)" in
    x86_64 | amd64) arch=x64 ;;
    aarch64 | arm64) arch=aarch64 ;;
    *) echo "Unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac

api="https://api.adoptium.net/v3/assets/latest/17/hotspot?architecture=$arch&image_type=jdk&os=$os&vendor=eclipse"
if ! read -r url sha name < <(curl -fsSL --retry 3 "$api" | python3 -I -c '
import json, sys
pkg = json.load(sys.stdin)[0]["binary"]["package"]
print(pkg["link"], pkg["checksum"], pkg["name"])
'); then
    echo "Could not get the Temurin 17 download link from $api" >&2
    exit 1
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

echo "Downloading $name"
curl -fSL --retry 3 -o "$tmp/$name" "$url"
if command -v sha256sum >/dev/null; then
    echo "$sha  $tmp/$name" | sha256sum -c -
else
    echo "$sha  $tmp/$name" | shasum -a 256 -c -
fi

mkdir -p "$tmp/x" .tools
tar -xzf "$tmp/$name" -C "$tmp/x"
top="$(find "$tmp/x" -mindepth 1 -maxdepth 1 -type d | head -1)"
dist=".tools/$(basename "$top")"
rm -rf "$dist"
mv "$top" "$dist"

# Link .tools/jdk-17 to the JDK home (on macOS that is <dist>/Contents/Home).
home="$(dirname "$(dirname "$(find "$dist" -path '*/bin/java' -type f | head -1)")")"
ln -sfn "${home#.tools/}" "$dest"
"$dest/bin/java" -version
