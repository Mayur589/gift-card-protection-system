#!/bin/sh
set -eu

# Only containers on the private Compose network can reach this listener.
printf '\nhost replication ledger 0.0.0.0/0 scram-sha-256\n' >> "$PGDATA/pg_hba.conf"
