#!/bin/sh
set -eu
install -d -m 0700 -o postgres -g postgres /archive/wal /archive/base
exec docker-entrypoint.sh "$@"
