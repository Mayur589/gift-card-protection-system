# Offline-first POS ledger

The cashier app records checkouts and receipts in terminal-local SQLite. Its sync process retries original event IDs through either backend replica. PostgreSQL commits each batch, its postings, and its Finance totals together. Each store closes its preceding business day at 02:00 local time. The worker sends immutable close reports through a transactional outbox.

## Try the cashier screen offline

Use an interactive terminal and Python 3.11 or later with curses support. This demo can record cash payments and open receipts without a backend.

```sh
python3 -m terminal.pos --db ./cashier-demo.sqlite \
  --store demo --terminal demo --incarnation first tui
```

Press **C**, enter `450` for USD 4.50, and follow the form to the receipt. Use the enrolled register and ledger URL below when you want to sync real sales.

## Run locally

Run `docker compose up` from the project folder to start the complete backend using local demo credentials. To run it in the background, use the commands below. Compose starts two API replicas behind Caddy, a PostgreSQL 18 primary and synchronous standby, a close and snapshot worker, and a physical backup job. The HTTPS port is bound to localhost. The interactive cashier runs on the host with Python 3.11 or later.

```sh
docker compose up -d
docker compose ps
docker compose cp proxy:/data/caddy/pki/authorities/local/root.crt /tmp/ledger-ca.crt
export LEDGER_CA_FILE=/tmp/ledger-ca.crt
export LEDGER_URL=https://localhost:8443
export FINANCE_TOKEN="${FINANCE_TOKEN:-ledger-local-demo-finance-2026-0123456789}"
export TERMINAL_TOKEN="$(openssl rand -hex 32)"
```

On first startup, wait for the proxy to appear in `docker compose ps` before copying the CA certificate. Set `LEDGER_HTTPS_PORT` and update `LEDGER_URL` if port 8443 is in use. Use fresh `POSTGRES_PASSWORD` and `FINANCE_TOKEN` values before the first startup of any shared deployment. The database password must be URL-safe.

Create a store and enroll a cash terminal once. Keep the terminal token for subsequent sessions with that enrollment.

```sh
docker compose run --rm migrate add-store -id shop -zone Asia/Kolkata
docker compose run --rm -e TERMINAL_TOKEN migrate enroll -store shop -terminal register -incarnation first

pos() {
  python3 -m terminal.pos --db ./register.sqlite --store shop --terminal register --incarnation first "$@"
}
pos tui
```

The cashier screen uses **C** for cash, **O** for online gift cards, **R** for recent receipts, and **S** for sync status. Terminals with a device witness also show **G** for offline gift cards. Use **Tab** or the arrow keys to move and **Enter** to confirm. The screen saves the receipt locally and syncs in the background. If an online checkout is interrupted, use **O** to resume the saved payment. Amounts use minor units, so enter `450` for USD 4.50. Set the initial currency with `pos tui --currency INR`.

You can also run each cashier action as a command.

```sh
pos checkout 450 USD --sale-id sale-1
pos receipt sale-1
pos sync
```

Use `pos sync --watch` to run the reconnect process continuously, and `pos status` to see the acknowledged local sequence, latest observed ledger position, pending dependencies, and rejected event IDs. Keep the same `--sale-id` for checkout retries. A receipt becomes available after the complete SQLite transaction commits. The journal uses WAL and `synchronous=FULL`.

Get the store-day totals with the Finance credential. Use the calendar date in the store's time zone.

```sh
curl --cacert "$LEDGER_CA_FILE" -H "Authorization: Bearer $FINANCE_TOKEN" \
  "$LEDGER_URL/v1/stores/shop/business-days/$(TZ=Asia/Kolkata date +%F)/totals"
```

## Ledger behavior

- Each event is identified by a stable ID and terminal sequence within an incarnation. Replaying an event returns `duplicate` and its recorded `original_status`. Reusing an accepted identity for another payload produces `event_identity_conflict`.
- Returns and voids reference a sale in the same store. A missing sale parks the reversal. The sale and eligible reversals post under the store lock in one transaction. A void reverses the sale's remaining amount. Gift-card tender and liability are recorded independently of the sale's amount. Returns and voids reverse sales, and gift-card refunds are outside this interface.
- Both ingest and close take the store lock before evaluating the cutoff. Before 02:00, yesterday can still receive original-day postings. Later events post to the current open day and retain their original dates. A report includes its ledger position and a position-bounded link to adjustments. Each adjustment includes the source event ID and original report link.
- Online authorization locks the card row and checks settled funds minus outstanding grants. A successful authorization debits the card and records tender and liability. The POS persists an authorization intent before making the request, retries with the same redemption ID, and finishes the sale locally after approval. An approved intent can be recovered after a lost response by running the same checkout again.
- Offline spending consumes a terminal-incarnation grant. Issuance preserves `settled balance − outstanding grants ≥ −exposure limit`. Settlement decreases both quantities by the same amount. A signed surrender states cumulative spend. Unused funds are released after those spends settle. Negative settled balances produce deficit records.
- Loyalty earns and burns apply once. The service records deficits and future earns reduce them. The terminal uses locally known estimates to decline burns when it knows the balance is insufficient. Feed a verified estimate with `pos loyalty-estimate ACCOUNT POINTS`, then record `pos earn ACCOUNT POINTS` or `pos burn ACCOUNT POINTS`.

To create a demonstration card and take an online payment, run:

```sh
docker compose run --rm migrate add-card -id card-1 -currency USD -balance 3000 -limit 2000
pos checkout-online 800 USD --card card-1 --sale-id sale-2
pos sync
```

The HTTP API, device provisioning, and recovery procedures are documented in [Operations](deploy/OPERATIONS.md).

## Known limits

- Offline gift-card payments require a device witness and a grant assigned before the outage. A lost or reset device can leave unused funds reserved until the prior spending is reconciled. The Linux TPM adapter is included. The automated signature and rollback checks use a test witness, and physical TPM validation remains outstanding.
- Returns and voids apply to sales from the same store. Gift-card refunds and cross-store returns are outside the submission. Offline loyalty burns can take an account negative until later earnings cover the deficit.
- The synchronous standby trades central write availability for durable acknowledgements. Failover requires operator fencing and a replacement synchronous standby. Docker volumes and the bundled credentials are for a local deployment. Production requires independent archive storage and site-specific security configuration.
- Report delivery requires a configured Finance receiver that deduplicates by the report ID. Without a receiver, close reports remain available through the Finance API and the outbox retains them for delivery.

## Verify

Run the automated suite against the local Compose database. The test container uses isolated schemas and cleans them up. The full recovery benchmark is opt-in and uses additional disk space.

```sh
docker compose run --rm --build tests
LEDGER_REPLAY_BENCH=1 docker compose run --rm tests \
  go test -v ./internal/ledger -run TestReplayTenMillion -count=1 -timeout 35m
```

For native testing, use Go 1.25 or later and set `LEDGER_TEST_DSN` to a disposable PostgreSQL database whose test user can create schemas. The cashier integration test uses Python and OpenSSL.

```sh
go test -race ./...
LEDGER_LOAD_FIXTURE=1 go test -v ./internal/httpapi -run TestCheckoutFixture100K -count=1
LEDGER_REPLAY_BENCH=1 go test -v ./internal/ledger -run TestReplayTenMillion -count=1 -timeout 35m
```

The 100,000-event fixture sends batches through both replicas, checks all ten store SHA-256 totals, and simulates a response lost after commit while issuing 50 Finance reads per second. The integration tests cover orphan handling, a close racing with ingest, a lost Finance delivery acknowledgement, concurrent online authorizations, 40 cards spread across two to five offline stores, loyalty deficits, and a real Python POS journal syncing over HTTP.

In a local PostgreSQL 18.6 run, the load fixture completed in 4.57 seconds with 228 Finance reads. At 10,000,000 events, a live comparison at the same ledger position measured 6.67 seconds for full replay and 17.73 milliseconds for snapshot replay with a 20,000-event tail. All three projections produced SHA-256 `e524086d96f0f3109fed1b90bfef596031ee1444994d00f252e796afc904dcfc`. The recovery benchmark seeds the log in bulk and measures rebuilding the daily totals projection.
