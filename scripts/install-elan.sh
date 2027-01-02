#!/bin/sh
# Installs the pinned release of elan for a CI job and puts it on the PATH of
# the next steps. elan then installs the toolchain of spec/lean/lean-toolchain.
set -eu
version=v4.2.4
sha256=42b94d4244e8353142c456ec0e4ca6528fd898a6c604d4059f494e706e431f63
dir=$(mktemp -d)
curl -sSfL -o "$dir/elan.tar.gz" \
  "https://github.com/leanprover/elan/releases/download/$version/elan-x86_64-unknown-linux-gnu.tar.gz"
echo "$sha256  $dir/elan.tar.gz" | sha256sum -c -
tar -xzf "$dir/elan.tar.gz" -C "$dir"
"$dir/elan-init" -y --default-toolchain none --no-modify-path
echo "$HOME/.elan/bin" >> "$GITHUB_PATH"
