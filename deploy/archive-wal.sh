#!/bin/sh
set -eu

file="/archive/wal/$2"
if [ -f "$file" ]; then
    cmp -s "$1" "$file"
    exit
fi
tmp="$file.partial"
cp "$1" "$tmp"
sync "$tmp"
mv "$tmp" "$file"
sync /archive/wal
