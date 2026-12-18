#!/bin/sh
set -eu
here=$(dirname "$0")
out=$1
mkdir -p "$(dirname "$out")"
# codesign signs the file name, and a build is byte-identical only under the
# same name, so it builds under the final name in a folder beside it, where
# the move is an atomic rename.
work=$(mktemp -d "$(dirname "$out")/.build.XXXXXX")
trap 'rm -rf "$work"' EXIT
built=$work/$(basename "$out")
for arch in arm64 x86_64; do
  swiftc -O -target "$arch-apple-macos27" "$here"/*.swift -o "$built-$arch"
done
lipo -create "$built-arm64" "$built-x86_64" -output "$built"
codesign --force --sign - "$built"
# Vision compiles its models once per helper file (60 to 400 s cold), so a
# rebuild with the same bytes keeps the old file (#3020).
cmp -s "$built" "$out" || mv "$built" "$out"
