"""SQLite journal and device-bound offline checkout for a single terminal."""
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import re
import sqlite3
import tempfile
from pathlib import Path
import subprocess
import uuid

MAX_AMOUNT = 1_000_000_000_000
ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}")


class JournalError(Exception):
    pass


def require_id(value):
    if not isinstance(value, str) or not ID.fullmatch(value) or value.startswith("online:"):
        raise JournalError("invalid identifier")
    return value


def require_amount(value):
    if type(value) is not int or not 0 < value <= MAX_AMOUNT:
        raise JournalError("amount must be a positive integer in range")
    return value


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def event_id():
    return str(uuid.uuid4())


def encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


class DeviceWitness:
    """Bridge to a provisioned, device-bound monotonic signing service."""

    def __init__(self, executable, terminal, incarnation, store):
        self.executable = executable
        self.identity = {"terminal": terminal, "incarnation": incarnation, "store": store}

    def _invoke(self, operation, **arguments):
        try:
            result = subprocess.run(
                [self.executable, operation],
                input=encode({**self.identity, **arguments}),
                capture_output=True, text=True, timeout=15, check=True,
            )
            reply = json.loads(result.stdout)
            if type(reply["counter"]) is not int or not 0 <= reply["counter"] < 2**63 - 1:
                raise ValueError("counter out of range")
            return reply
        except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as err:
            raise JournalError("device witness unavailable") from err

    def read(self):
        reply = self._invoke("read")
        if not isinstance(reply.get("device_key"), str):
            raise JournalError("device witness returned no signing key")
        return reply["counter"], reply["device_key"]

    def advance(self, expected, message=None):
        encoded = base64.b64encode(message).decode() if message else None
        reply = self._invoke("advance", expected=expected, message=encoded)
        if reply["counter"] != expected + 1:
            raise JournalError("device witness did not advance exactly once")
        if message:
            try:
                if 8 <= len(base64.b64decode(reply["signature"], validate=True)) <= 72:
                    return reply["signature"]
            except (ValueError, KeyError, TypeError) as err:
                raise JournalError("device witness returned an invalid signature") from err
            raise JournalError("device witness returned an invalid signature")
        return None


class Journal:
    def __init__(self, path, terminal, incarnation, store, witness=None):
        self.identity = tuple(map(require_id, (terminal, incarnation, store)))
        self.witness = witness
        self.db = sqlite3.connect(path, isolation_level=None, timeout=15)
        self.db.row_factory = sqlite3.Row
        try:
            self._initialize()
        except BaseException:
            self.db.close()
            raise

    def _initialize(self):
        if self.db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
            raise JournalError("terminal journal requires SQLite WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS terminal_state (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            terminal TEXT NOT NULL, incarnation TEXT NOT NULL, store TEXT NOT NULL,
            sequence INTEGER NOT NULL DEFAULT 0,
            acknowledged_sequence INTEGER NOT NULL DEFAULT 0,
            ledger_position INTEGER NOT NULL DEFAULT 0,
            witness_counter INTEGER NOT NULL DEFAULT 0, witness_key TEXT,
            witness_message TEXT, witness_signature TEXT
          );
          CREATE TABLE IF NOT EXISTS pending_events (
            sequence INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, body TEXT NOT NULL,
            outcome TEXT, reason TEXT, position INTEGER
          );
          CREATE TABLE IF NOT EXISTS receipts (id TEXT PRIMARY KEY, body TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS checkout_intents (
            sale_id TEXT PRIMARY KEY, request TEXT NOT NULL, decision TEXT
          );
          CREATE INDEX IF NOT EXISTS unfinished_checkout_intents ON checkout_intents(sale_id)
            WHERE decision IS NULL;
          CREATE TABLE IF NOT EXISTS offline_allowances (
            id TEXT PRIMARY KEY, card TEXT NOT NULL, currency TEXT NOT NULL,
            amount INTEGER NOT NULL CHECK(amount > 0),
            spent INTEGER NOT NULL DEFAULT 0 CHECK(spent >= 0 AND spent <= amount),
            surrendered INTEGER NOT NULL DEFAULT 0
          );
          CREATE TABLE IF NOT EXISTS loyalty_estimates (
            id TEXT PRIMARY KEY, points INTEGER NOT NULL
          );
        """)
        with self.transaction():
            self.db.execute(
                "INSERT OR IGNORE INTO terminal_state (singleton,terminal,incarnation,store) VALUES (1,?,?,?)",
                self.identity,
            )
            row = self.db.execute("SELECT terminal,incarnation,store FROM terminal_state").fetchone()
            if tuple(row) != self.identity:
                raise JournalError("journal belongs to another terminal incarnation")

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def _queue(self, kind, identifier=None, occurred_at=None, **fields):
        sequence = self.db.execute("UPDATE terminal_state SET sequence=sequence+1 RETURNING sequence").fetchone()[0]
        event = {
            "id": require_id(identifier) if identifier else event_id(), "sequence": sequence,
            "type": kind, "occurred_at": occurred_at or utc_now(), **fields,
        }
        self.db.execute("INSERT INTO pending_events (sequence,id,body) VALUES (?,?,?)",
                        (sequence, event["id"], encode(event)))
        return event

    def _witness_counter(self, enrolled_key=None):
        if self.witness is None:
            raise JournalError("offline gift cards require a device witness")
        count, stored_key, message, signature = self.db.execute(
            "SELECT witness_counter,witness_key,witness_message,witness_signature FROM terminal_state"
        ).fetchone()
        device_counter, device_key = self.witness.read()
        expected_key = enrolled_key if stored_key is None else stored_key
        if expected_key is None or device_key != expected_key or (enrolled_key and enrolled_key != expected_key):
            raise JournalError("offline witness does not match the enrolled device")
        if device_counter != count:
            raise JournalError("offline journal differs from device witness; re-enroll and reconcile")
        digest = self._allowance_digest()
        if count or stored_key:
            if not message or not signature:
                raise JournalError("offline journal seal is missing")
            parts = message.split("\n")
            if (len(parts) not in (6, 13) or tuple(parts[1:4]) != self.identity
                    or parts[4] != str(count) or parts[-1] != digest):
                raise JournalError("offline journal seal does not match the current allowances")
            self._verify_seal(device_key, message, signature)
        elif self.db.execute("SELECT EXISTS(SELECT 1 FROM offline_allowances)").fetchone()[0]:
            raise JournalError("unsealed offline allowances")
        return count

    def _allowance_digest(self):
        rows = self.db.execute(
            "SELECT id,card,currency,amount,spent,surrendered FROM offline_allowances ORDER BY id"
        )
        return hashlib.sha256(encode([tuple(row) for row in rows]).encode()).hexdigest()

    @staticmethod
    def _verify_seal(device_key, message, signature):
        try:
            with tempfile.TemporaryDirectory() as temporary:
                key_file = Path(temporary) / "public.der"
                key_file.write_bytes(base64.b64decode(device_key, validate=True))
                sig_file = Path(temporary) / "signature"
                sig_file.write_bytes(base64.b64decode(signature, validate=True))
                subprocess.run(
                    ["openssl", "dgst", "-sha256", "-keyform", "DER", "-verify", key_file, "-signature", sig_file],
                    input=message.encode(), check=True, capture_output=True, timeout=5,
                )
        except (OSError, ValueError, subprocess.SubprocessError) as err:
            raise JournalError("invalid offline journal seal") from err

    def _advance(self, counter, event=None):
        digest = self._allowance_digest()
        if event is None:
            words = ("ledger-state-v1", *self.identity, counter + 1, digest)
        else:
            event["device_counter"] = counter + 1
            event["device_state_sha256"] = digest
            occurred = datetime.fromisoformat(event["occurred_at"])
            elapsed = occurred - datetime(1970, 1, 1, tzinfo=timezone.utc)
            micros = (elapsed.days * 86400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds
            words = ("ledger-device-v1", *self.identity, counter + 1, event["id"], event["sequence"],
                     micros, event["type"], event["grant_id"], event.get("sale_id", ""), event["amount"], digest)
        message = "\n".join(map(str, words))
        signature = self.witness.advance(counter, message.encode())
        device_key = self.db.execute("SELECT witness_key FROM terminal_state").fetchone()[0]
        self._verify_seal(device_key, message, signature)
        self.db.execute("UPDATE terminal_state SET witness_counter=?,witness_message=?,witness_signature=?",
                        (counter + 1, message, signature))
        if event is not None:
            event["device_signature"] = signature
            self.db.execute("UPDATE pending_events SET body=? WHERE sequence=?",
                            (encode(event), event["sequence"]))

    def import_allowances(self, allowances, enrolled_key):
        if self.witness is None or not allowances:
            return
        with self.transaction():
            count = self._witness_counter(enrolled_key)
            inserted = False
            for grant in allowances:
                identifier = require_id(grant["id"])
                card = require_id(grant["card_id"])
                currency = self._currency(grant["currency"])
                amount = require_amount(grant["amount"])
                row = self.db.execute("SELECT * FROM offline_allowances WHERE id=?", (identifier,)).fetchone()
                if row is not None:
                    if (row["card"], row["currency"], row["amount"]) != (card, currency, amount):
                        raise JournalError("central grant identity or amount changed")
                    if grant["settled"] > row["spent"]:
                        raise JournalError("central settlement exceeds journal spend; reconcile before offline use")
                    continue
                if grant["settled"] != 0:
                    raise JournalError("a partially spent grant is missing from the local journal")
                self.db.execute("INSERT INTO offline_allowances (id,card,currency,amount) VALUES (?,?,?,?)",
                                (identifier, card, currency, amount))
                inserted = True
            if inserted:
                self.db.execute("UPDATE terminal_state SET witness_key=?", (enrolled_key,))
                self._advance(count)

    @staticmethod
    def _currency(currency):
        if not isinstance(currency, str) or not re.fullmatch(r"[A-Z]{3}", currency):
            raise JournalError("currency must be a three-letter uppercase code")
        return currency

    def _receipt(self, sale, payment):
        receipt = {"sale_id": sale["id"], "amount": sale["amount"], "currency": sale["currency"],
                   "occurred_at": sale["occurred_at"], "payment": payment}
        self.db.execute("INSERT INTO receipts VALUES (?,?)", (sale["id"], encode(receipt)))
        return receipt

    def checkout(self, amount, currency, sale_id=None, grant_id=None, gift_amount=None):
        require_amount(amount)
        self._currency(currency)
        if grant_id is not None:
            require_id(grant_id)
            gift_amount = require_amount(gift_amount if gift_amount is not None else amount)
            if gift_amount > amount:
                raise JournalError("gift-card tender exceeds the sale")
        elif gift_amount is not None:
            raise JournalError("offline tender requires a grant ID")
        with self.transaction():
            if sale_id is not None:
                require_id(sale_id)
                receipt = self.receipt(sale_id)
                if receipt is not None:
                    payment = receipt["payment"]
                    expected = {"type": "cash"} if not grant_id else {
                        "type": "gift_card_offline", "grant_id": grant_id, "amount": gift_amount}
                    if (receipt["amount"], receipt["currency"], payment) != (amount, currency, expected):
                        raise JournalError("checkout ID already belongs to another payment")
                    return receipt
                if self.db.execute("SELECT 1 FROM checkout_intents WHERE sale_id=?", (sale_id,)).fetchone():
                    raise JournalError("checkout ID belongs to an online authorization")
            sale = self._queue("sale", sale_id, amount=amount, currency=currency)
            payment = {"type": "cash"}
            if grant_id is not None:
                count = self._witness_counter()
                changed = self.db.execute(
                    "UPDATE offline_allowances SET spent=spent+? WHERE id=? AND currency=? "
                    "AND surrendered=0 AND amount-spent>=?", (gift_amount, grant_id, currency, gift_amount),
                )
                if changed.rowcount != 1:
                    raise JournalError("insufficient local gift-card allowance")
                event = self._queue("gift_card_offline", sale_id=sale["id"], grant_id=grant_id,
                                    amount=gift_amount, occurred_at=sale["occurred_at"])
                self._advance(count, event)
                payment = {"type": "gift_card_offline", "grant_id": grant_id, "amount": gift_amount}
            return self._receipt(sale, payment)

    def checkout_online(self, client, sale_id, amount, currency, card_id, gift_amount=None):
        require_id(sale_id)
        require_id(card_id)
        require_amount(amount)
        self._currency(currency)
        gift_amount = require_amount(gift_amount if gift_amount is not None else amount)
        if gift_amount > amount:
            raise JournalError("gift-card tender exceeds the sale")
        with self.transaction():
            row = self.db.execute("SELECT request,decision FROM checkout_intents WHERE sale_id=?", (sale_id,)).fetchone()
            receipt = self.receipt(sale_id)
            request = {"sale_id": sale_id, "amount": amount, "currency": currency, "card_id": card_id,
                       "gift_amount": gift_amount}
            if row is None:
                if receipt is not None:
                    raise JournalError("checkout ID already belongs to another payment")
                request["redemption_id"] = event_id()
                self.db.execute("INSERT INTO checkout_intents VALUES (?,?,NULL)", (sale_id, encode(request)))
            else:
                stored = json.loads(row["request"])
                request["redemption_id"] = stored["redemption_id"]
                if request != stored:
                    raise JournalError("online checkout parameters changed")
                if row["decision"] is not None:
                    return receipt or json.loads(row["decision"])
        decision = client.authorize({"redemption_id": request["redemption_id"], "sale_id": sale_id,
                                     "amount": gift_amount, "card_id": card_id, "currency": currency})
        if decision.get("redemption_id") != request["redemption_id"] or decision.get("status") not in ("approved", "declined"):
            raise JournalError("invalid online authorization response")
        with self.transaction():
            receipt = self.receipt(sale_id)
            if receipt is not None:
                return receipt
            self.db.execute("UPDATE checkout_intents SET decision=? WHERE sale_id=?", (encode(decision), sale_id))
            if decision["status"] == "declined":
                return decision
            sale = self._queue("sale", sale_id, amount=amount, currency=currency)
            return self._receipt(sale, {"type": "gift_card_online", "redemption_id": request["redemption_id"],
                                        "amount": gift_amount})

    def release(self, grant_id):
        require_id(grant_id)
        with self.transaction():
            count = self._witness_counter()
            row = self.db.execute(
                "UPDATE offline_allowances SET surrendered=1 WHERE id=? AND surrendered=0 RETURNING spent",
                (grant_id,),
            ).fetchone()
            if row is None:
                raise JournalError("allowance missing or already surrendered")
            event = self._queue("allowance_release", grant_id=grant_id, amount=row["spent"])
            self._advance(count, event)
            return event["id"]

    def reverse(self, sale_id, amount=None):
        require_id(sale_id)
        with self.transaction():
            if amount is None:
                return self._queue("void", sale_id=sale_id)["id"]
            return self._queue("return", sale_id=sale_id, amount=require_amount(amount))["id"]

    def set_loyalty_estimate(self, account, points):
        require_id(account)
        if type(points) is not int or not -MAX_AMOUNT <= points <= MAX_AMOUNT:
            raise JournalError("invalid points estimate")
        with self.transaction():
            self.db.execute("INSERT INTO loyalty_estimates VALUES (?,?) ON CONFLICT(id) DO UPDATE SET points=excluded.points",
                            (account, points))

    def loyalty(self, account, points, burn=False):
        require_id(account)
        require_amount(points)
        with self.transaction():
            row = self.db.execute("SELECT points FROM loyalty_estimates WHERE id=?", (account,)).fetchone()
            if row is not None:
                if burn and row["points"] < points:
                    raise JournalError("insufficient known loyalty points")
                remaining = row["points"] + (-points if burn else points)
                if not -(2**63) <= remaining < 2**63:
                    raise JournalError("local points estimate exceeds integer range")
                self.db.execute("UPDATE loyalty_estimates SET points=? WHERE id=?", (remaining, account))
            return self._queue("loyalty_burn" if burn else "loyalty_earn", account_id=account, amount=points)["id"]

    def receipt(self, sale_id):
        row = self.db.execute("SELECT body FROM receipts WHERE id=?", (sale_id,)).fetchone()
        return json.loads(row["body"]) if row else None

    def recent_receipts(self, limit=20):
        rows = self.db.execute("SELECT body FROM receipts ORDER BY rowid DESC LIMIT ?", (limit,))
        return [json.loads(row["body"]) for row in rows]

    def pending_online_checkout(self):
        row = self.db.execute(
            "SELECT request FROM checkout_intents WHERE decision IS NULL ORDER BY rowid LIMIT 1"
        ).fetchone()
        return json.loads(row["request"]) if row else None

    def batch(self, pending=False, after=0):
        sql = "outcome='pending'" if pending else "outcome IS NULL"
        rows = self.db.execute(f"SELECT body FROM pending_events WHERE ({sql}) AND sequence>? ORDER BY sequence LIMIT 500", (after,))
        return [json.loads(row["body"]) for row in rows]

    def acknowledge(self, events, outcomes):
        if not isinstance(outcomes, list) or len(events) != len(outcomes):
            raise JournalError("incomplete acknowledgement")
        with self.transaction():
            for event, result in zip(events, outcomes, strict=True):
                if not isinstance(result, dict):
                    raise JournalError("invalid acknowledgement")
                status = result.get("status")
                if status == "duplicate":
                    status = result.get("original_status")
                position = result.get("position", 0)
                if event["id"] != result.get("id") or status not in ("posted", "rejected", "pending"):
                    raise JournalError("invalid acknowledgement")
                if type(position) is not int or not 0 <= position < 2**63:
                    raise JournalError("invalid acknowledgement ledger position")
                self.db.execute(
                    "UPDATE pending_events SET outcome=?,reason=?,position=? "
                    "WHERE id=? AND (outcome IS NULL OR outcome='pending')",
                    (status, result.get("reason"), position, event["id"]),
                )
                self.db.execute("UPDATE terminal_state SET ledger_position=max(ledger_position,?)", (position,))
            self.db.execute("""
                UPDATE terminal_state SET acknowledged_sequence=COALESCE(
                    (SELECT min(sequence)-1 FROM pending_events WHERE outcome IS NULL),sequence)
            """)

    def status(self):
        state = dict(self.db.execute(
            "SELECT terminal,incarnation,store,sequence,acknowledged_sequence,ledger_position,witness_counter "
            "FROM terminal_state").fetchone())
        state["events"] = {row[0] or "unacknowledged": row[1] for row in
                           self.db.execute("SELECT outcome,count(*) FROM pending_events GROUP BY outcome")}
        state["rejections"] = [dict(row) for row in self.db.execute(
            "SELECT id, reason FROM pending_events WHERE outcome='rejected' ORDER BY sequence DESC LIMIT 20")]
        return state
