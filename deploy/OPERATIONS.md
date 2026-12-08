# Ledger operations

## HTTP API

Use UTF-8 JSON and an `Authorization: Bearer TOKEN` header. Request bodies are limited to 1 MiB. IDs use letters, digits, underscores, periods, colons, and hyphens. Monetary values are signed integer minor units in reporting. Requests that supply a payment amount use a positive integer capped at one trillion minor units.

| Method and path | Credential | Request and result |
| --- | --- | --- |
| `POST /v1/event-batches` | Terminal | Submit `store_id`, `terminal_id`, `incarnation`, and 1–500 `events`. Each event carries `id`, `sequence`, `type`, and RFC 3339 `occurred_at`, plus the fields for its kind. The response contains committed `outcomes` in request order. |
| `POST /v1/gift-card-authorizations` | Terminal | Submit `redemption_id`, `card_id`, `sale_id`, `amount`, and optionally `currency`. The result is `approved` or `declined`. Reusing a redemption ID with different terms returns 409. |
| `GET /v1/terminals/{terminalId}/allowances` | Same terminal | Returns the current incarnation, enrolled signing key, and active grants. `amount` is the issued amount and `settled` is the amount already reported to the service. The terminal draws from its journal's local remainder. |
| `GET /v1/stores/{storeId}/business-days/{day}/totals` | Finance | Returns open or closed status, the ledger position, immutable totals once closed, and the adjustment URL. Closed reports include the recorded close time. |
| `GET /v1/stores/{storeId}/business-days/{day}/adjustments` | Finance | Returns up to 200 adjustments in posting order. Keep the returned `through` value for subsequent pages and pass the final row's position as `after`. |

A `sale` carries `currency` and `amount`. A `return` carries `sale_id` and `amount`. A `void` carries `sale_id`. Loyalty events `loyalty_earn` and `loyalty_burn` carry `account_id` and `amount` in points. The terminal's device witness signs `gift_card_offline` and `allowance_release`. Offline redemption also carries `sale_id`. An allowance release uses `amount` for its cumulative spend, including zero. Use the terminal application to generate these protected events.

Keep event IDs and payloads fixed when retrying. A `pending` outcome acknowledges durable receipt, and the terminal checks for a later decision. A retry returns `duplicate` with the current `original_status`. A terminal clock may be up to five minutes ahead within the current store-local day; correct clock errors before checkout.

## Device enrollment and reconciliation

A terminal can take cash, online gift-card payments, and offline loyalty activity with a standard enrollment. Offline gift-card acceptance requires an enrolled device witness. The included Linux implementation uses a dedicated physical TPM 2.0, a non-exportable P-256 signing key, and a nonvolatile monotonic counter. The cashier account must run the journal and witness on the same device. Use a trusted OS and TPM resource manager, restrict access to the witness and auth files, and protect TPM hierarchy administration.

Provision a new TPM signing object per incarnation with `fixedtpm`, `fixedparent`, `sensitivedataorigin`, `userwithauth`, and `sign`. Use a P-256 ECDSA SHA-256 signing object and make it persistent. Provision a dedicated TPM NV counter with `nt=counter`, `authread`, and `authwrite`. Initialize it with one increment, then read its eight-byte big-endian value as the baseline. Record this baseline at enrollment and retain the protected configuration independently of the SQLite journal. Export the persistent key's public part using `tpm2_readpublic -f der` and base64-encode the DER bytes. The upstream manuals describe key authorization and NV counter provisioning. [TPM signing](https://tpm2-tools.readthedocs.io/en/latest/man/tpm2_sign.1/), [TPM NV counters](https://tpm2-tools.readthedocs.io/en/latest/man/tpm2_nvincrement.1/)

The `LEDGER_TPM_CONFIG` file is a protected JSON configuration with these fields:

| Field | Value |
| --- | --- |
| `terminal`, `incarnation`, `store` | The identifiers registered with the central service |
| `nv_index`, `key_handle` | TPM NV index and persistent signing key handle, as hexadecimal strings |
| `nv_auth_file`, `key_auth_file` | Absolute paths to auth files in tpm2-tools `file:` format |
| `counter_baseline` | Exact integer read from the initialized, dedicated counter |
| `device_key` | Base64 of the enrolled P-256 public key in DER SubjectPublicKeyInfo format |
| `lock_file` | A protected per-device lock path for serialized counter updates |

Enroll the key with `enroll -device-key BASE64` and set `DEVICE_WITNESS` to the absolute path of `terminal/tpm_witness.py`. Configure `TPM2TOOLS_TCTI` for the device if the default resource manager is unsuitable. Enroll a hardware-backed terminal before using its incarnation for offline cards. Issue an allowance with:

```sh
docker compose run --rm migrate issue-grant \
  -store shop -terminal register -incarnation first -card card-1 -grant grant-1 -amount 2500
pos sync
pos checkout 1000 USD --sale-id sale-3 --grant grant-1
pos release grant-1
pos sync
```

The witness advances for grant imports, offline spends, and surrender. Each advance signs the new counter and a SHA-256 digest of the resulting local allowance state. The central service checks event signatures and rejects reused device counters. Cashier checkout verifies the device counter and journal seal before spending. A crash between incrementing the TPM counter and committing SQLite causes a mismatch. Preserve the journal and reconcile it before enabling further offline gift-card spending.

After a loss, reset, or replacement, enroll a fresh incarnation with a new key and a new journal. Re-enrollment retires the old incarnation from online authorization and grant issuance. A recovered old device can still sync prior activity and send signed surrenders. Revoke a lost credential if necessary with `revoke -store STORE -terminal TERMINAL -incarnation INCARNATION`. Revocation blocks its uploads and preserves reservations. An unreconciled grant blocks new grants to the same logical terminal. Retain the outstanding reservation when the prior spend and unused amounts cannot be established. Use a known, reconciled journal to surrender unused allowances before retiring the credential.

## Finance delivery

Set `FINANCE_REPORT_URL` to a Finance HTTPS receiver and set `FINANCE_REPORT_TOKEN` when the receiver requires a bearer credential. The worker posts the same immutable report with the `Idempotency-Key` header `STORE/DAY`. The receiver should commit its own deduplication key with the delivered report before replying with HTTP 2xx. A timeout or failure leaves the outbox entry available for retry with backoff. With no receiver configured, Finance can read the totals API and delivery stays queued.

## Projection recovery

The worker saves a consistent daily-totals snapshot to `/archive/projections/latest.json` in its archive volume. A snapshot includes the ledger identity and per-store posting positions. Its checksum covers the manifest and totals. Restore into a shadow projection, compare SHA-256 across canonical sorted totals, then publish the replacement with `restore`. Promotion checks the store positions again and aborts if the posting log advanced during the build. Readers see either the old projection or the replacement.

```sh
docker compose exec worker ledger verify-replay -snapshot /archive/projections/latest.json
docker compose exec worker ledger restore -snapshot /archive/projections/latest.json
```

Omit `-snapshot` to rebuild entirely from the append-only postings. Use a snapshot from the same recovery history. After point-in-time recovery, discard snapshots taken after the chosen recovery target and use full replay if the lineage is uncertain. The full PostgreSQL backup covers operational tables, immutable close reports, and the outbox in addition to the posting log.

## Physical backup and failover

Compose writes verified base backups to `/archive/base` and copies archived WAL to `/archive/wal`. Treat these local volumes as a development deployment. In production, use independent durable archive storage with retention, encryption, and tested point-in-time restores. Use TLS and separate database roles for migration, application, replication, backup, and reporting. Grant the application sufficient access to observe standby progress, including `pg_read_all_stats` when using a dedicated application role.

For point-in-time recovery, restore the selected verified base backup into a fresh data directory. Configure `restore_command` to read WAL from the archive and set the desired recovery target before starting with `recovery.signal`. Keep only one authorized writer during recovery. Verify the projection and reconcile pending Finance deliveries before reopening access.

Compose sets `synchronous_standby_names` to the named standby and the backend uses `synchronous_commit=on`. Successful write responses also require the configured standby to have flushed the primary's WAL position. This covers retries that read a decision committed locally during an interrupted synchronous wait. Loss of that standby stalls or fails writes while it is unavailable.

For failover, fence the former primary and confirm it cannot accept writes before promoting the synchronous standby. Point both replicas and the worker to the promoted writer. Provision a new synchronous standby and update the role, server setting, and `REQUIRED_SYNC_STANDBY` together before reopening writes. Rebuild or rewind the former primary before returning it to service as a standby. [PostgreSQL synchronous replication](https://www.postgresql.org/docs/18/warm-standby.html#SYNCHRONOUS-REPLICATION)
