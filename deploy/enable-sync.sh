#!/bin/sh
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD"
for attempt in $(seq 1 120); do
    streaming="$(psql -h postgres -U ledger -d ledger -Atqc \
        "SELECT count(*) FROM pg_stat_replication WHERE application_name='ledger_standby' AND state='streaming'" || true)"
    if [ "$streaming" = "1" ]; then
        psql -h postgres -U ledger -d ledger -v ON_ERROR_STOP=1 \
            -c "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (ledger_standby)'" \
            -c "SELECT pg_reload_conf()"
        exit 0
    fi
    sleep 2
done
echo "No streaming standby reached readiness" >&2
exit 1
