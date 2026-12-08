#!/bin/sh
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD"
if [ "$(id -u)" = "0" ]; then
    exec gosu postgres /bin/sh "$0" "$@"
fi
umask 077
while true; do
    stamp="$(date -u +%Y%m%dT%H%M%SZ)"
    path="/archive/base/$stamp"
    pg_basebackup -h postgres -U ledger -D "$path.partial" -X stream --checkpoint=spread
    pg_verifybackup "$path.partial"
    mv "$path.partial" "$path"
    sync /archive/base
    sleep 86400
done
