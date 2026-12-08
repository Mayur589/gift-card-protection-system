#!/bin/sh
set -eu
umask 077

pgdata="$PGDATA"
pgpass=/var/lib/postgresql/standby.pgpass
install -d -m 0700 -o postgres -g postgres "$(dirname "$pgdata")"
# Use a passfile so the password is absent from postgresql.auto.conf.
escaped="$(printf '%s' "$POSTGRES_PASSWORD" | sed 's/[\\:]/\\&/g')"
printf 'postgres:5432:*:ledger:%s\n' "$escaped" > "$pgpass"
chown postgres:postgres "$pgpass"
chmod 0600 "$pgpass"
connection="host=postgres user=ledger application_name=ledger_standby passfile=$pgpass"
if [ ! -f "$pgdata/PG_VERSION" ]; then
    if [ -d "$pgdata" ] && ! rmdir "$pgdata"; then
        echo "Standby data path is nonempty without a PostgreSQL version file" >&2
        exit 1
    fi
    staging="$(mktemp -d "$(dirname "$pgdata")/.ledger-standby.XXXXXX")"
    trap 'rm -rf -- "$staging"' EXIT
    chown postgres:postgres "$staging"
    gosu postgres pg_basebackup --dbname="$connection" -D "$staging" -R -X stream --checkpoint=fast
    mv "$staging" "$pgdata"
    trap - EXIT
fi
if [ ! -f "$pgdata/standby.signal" ]; then
    echo "Standby was promoted. Fence it and provision a fresh standby before rejoining." >&2
    exit 1
fi
exec gosu postgres postgres -D "$pgdata" -c archive_mode=off -c synchronous_standby_names=''
