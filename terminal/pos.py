"""Cashier commands and the POS sync process. Run with python3 -m terminal.pos."""
import argparse
import json
import os
import sqlite3
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from terminal.journal import DeviceWitness, Journal, JournalError, encode
from terminal.sync import TerminalSync


class NoRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, message, headers, new_url):
        return None


class Client:
    def __init__(self, base_url, token):
        endpoint = urllib.parse.urlsplit(base_url)
        local_http = endpoint.scheme == "http" and endpoint.hostname in ("127.0.0.1", "::1", "localhost")
        if (not endpoint.hostname or endpoint.username is not None or endpoint.query or endpoint.fragment
                or (endpoint.scheme != "https" and not local_http)):
            raise JournalError("use the HTTPS ledger endpoint")
        if not token:
            raise JournalError("TERMINAL_TOKEN is required for network requests")
        self.base_url = base_url.rstrip("/")
        self.token = token
        root = os.environ.get("LEDGER_CA_FILE")
        tls = ssl.create_default_context(cafile=root)
        self.opener = urllib.request.build_opener(NoRedirects(), urllib.request.HTTPSHandler(context=tls))

    def request(self, path, payload=None):
        headers = {"Authorization": "Bearer " + self.token}
        data = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = encode(payload).encode()
        request = urllib.request.Request(self.base_url + path, data=data, headers=headers)
        try:
            with self.opener.open(request, timeout=30) as response:
                body = response.read(2**20 + 1)
                if len(body) > 2**20:
                    raise JournalError("ledger response exceeds size limit")
                reply = json.loads(body)
                if not isinstance(reply, dict):
                    raise JournalError("invalid ledger response")
                return reply
        except urllib.error.HTTPError as err:
            raise JournalError(f"ledger returned HTTP {err.code}") from err
        except (OSError, ValueError) as err:
            raise JournalError("ledger response unavailable; retry preserves the original IDs") from err

    def authorize(self, payload):
        return self.request("/v1/gift-card-authorizations", payload)

    def upload_events(self, identity, events):
        terminal, incarnation, store = identity
        reply = self.request("/v1/event-batches", {
            "terminal_id": terminal, "incarnation": incarnation, "store_id": store, "events": events,
        })
        return reply.get("outcomes")

    def fetch_allowances(self, terminal):
        return self.request("/v1/terminals/" + urllib.parse.quote(terminal, safe="") + "/allowances")


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    root.add_argument("--db", required=True)
    root.add_argument("--terminal", required=True)
    root.add_argument("--incarnation", required=True)
    root.add_argument("--store", required=True)
    root.add_argument("--url", default=os.environ.get("LEDGER_URL", "http://127.0.0.1:8080"))
    root.add_argument("--witness", default=os.environ.get("DEVICE_WITNESS"))
    commands = root.add_subparsers(dest="command", required=True)
    for name in ("checkout", "checkout-online"):
        checkout = commands.add_parser(name)
        checkout.add_argument("amount", type=int)
        checkout.add_argument("currency")
        checkout.add_argument("--sale-id", required=name == "checkout-online")
        checkout.add_argument("--gift-amount", type=int)
        if name == "checkout":
            checkout.add_argument("--grant")
        else:
            checkout.add_argument("--card", required=True)
    commands.add_parser("receipt").add_argument("sale_id")
    commands.add_parser("release").add_argument("grant")
    commands.add_parser("void").add_argument("sale_id")
    refund = commands.add_parser("return")
    refund.add_argument("sale_id")
    refund.add_argument("amount", type=int)
    for kind in ("earn", "burn", "loyalty-estimate"):
        loyalty = commands.add_parser(kind)
        loyalty.add_argument("account")
        loyalty.add_argument("points", type=int)
    sync = commands.add_parser("sync")
    sync.add_argument("--watch", action="store_true")
    commands.add_parser("status")
    tui = commands.add_parser("tui", help="open the interactive cashier screen")
    tui.add_argument("--currency", default="USD", help="default currency for checkout forms")
    return root


def run(journal, args):
    command = args.command
    if command == "checkout":
        return journal.checkout(args.amount, args.currency, args.sale_id, args.grant, args.gift_amount)
    if command == "receipt":
        receipt = journal.receipt(args.sale_id)
        if receipt is None:
            raise JournalError("receipt not found")
        return receipt
    if command == "release":
        return {"event_id": journal.release(args.grant)}
    if command in ("void", "return"):
        return {"event_id": journal.reverse(args.sale_id, getattr(args, "amount", None))}
    if command in ("earn", "burn"):
        return {"event_id": journal.loyalty(args.account, args.points, burn=command == "burn")}
    if command == "loyalty-estimate":
        journal.set_loyalty_estimate(args.account, args.points)
        return {"account": args.account, "points": args.points}
    if command == "status":
        return journal.status()
    client = Client(args.url, os.environ.get("TERMINAL_TOKEN"))
    if command == "checkout-online":
        return journal.checkout_online(client, args.sale_id, args.amount, args.currency, args.card, args.gift_amount)
    sync = TerminalSync(journal, client)
    if not args.watch:
        sync.run_once()
        return journal.status()
    while True:
        try:
            sync.run_once()
        except JournalError as err:
            print(err, file=sys.stderr, flush=True)
            delay = sync.next_delay(failed=True)
        else:
            delay = sync.next_delay(failed=False)
        time.sleep(delay)


def main():
    os.umask(0o077)
    args = parser().parse_args()
    witness = DeviceWitness(args.witness, args.terminal, args.incarnation, args.store) if args.witness else None
    journal = None
    try:
        journal = Journal(args.db, args.terminal, args.incarnation, args.store, witness)
        if args.command == "tui":
            try:
                from terminal.tui import open_register
            except ModuleNotFoundError as err:
                if err.name not in ("curses", "_curses"):
                    raise
                raise JournalError("The cashier screen needs Python with curses support.") from err

            def make_client():
                return Client(args.url, os.environ.get("TERMINAL_TOKEN"))

            open_register(journal, args.db, make_client, args.currency)
        else:
            print(encode(run(journal, args)))
    except (JournalError, sqlite3.Error, OSError) as err:
        print(err, file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 0
    finally:
        if journal is not None:
            journal.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
