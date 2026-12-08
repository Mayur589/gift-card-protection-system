"""Keyboard-driven cashier register over the existing terminal journal."""
import curses
from datetime import datetime
import re
import sqlite3
import sys
import threading
import time

from terminal.journal import Journal, JournalError, event_id, require_amount
from terminal.sync import TerminalSync

ENTER = ("\n", "\r", curses.KEY_ENTER)
BACK = ("\x1b", "q")
PAYMENT_LABELS = {
    "cash": "Cash",
    "gift_card_online": "Online gift card",
    "gift_card_offline": "Offline gift card",
}


def parse_amount(text):
    if not re.fullmatch(r"[0-9]{1,13}", text):
        raise JournalError("Enter a whole amount in minor units, such as 450 for USD 4.50.")
    return require_amount(int(text))


def money(amount, currency):
    if currency == "USD":
        whole, cents = divmod(amount, 100)
        return f"USD {whole:,}.{cents:02d}"
    return f"{amount:,} {currency} minor units"


class SyncWorker:
    def __init__(self, client, path, journal):
        self.status = "Sync waiting"
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, args=(client, path, journal.identity, journal.witness), daemon=True,
        )
        self._thread.start()

    def request(self):
        self._wake.set()

    def close(self):
        self._stop.set()
        self._wake.set()
        self._thread.join(timeout=0.2)

    def _run(self, client, path, identity, witness):
        journal = None
        try:
            journal = Journal(path, *identity, witness)
            sync = TerminalSync(journal, client)
            while not self._stop.is_set():
                self._wake.clear()
                self.status = "Checking for uploads..."
                try:
                    sync.run_once()
                except (JournalError, sqlite3.Error, OSError) as err:
                    self.status = f"Sync retrying | {err}"
                    delay = sync.next_delay(failed=True)
                else:
                    self.status = "Last sync check " + datetime.now().strftime("%H:%M:%S")
                    delay = sync.next_delay(failed=False)
                self._wake.wait(delay)
        except (JournalError, sqlite3.Error, OSError) as err:
            self.status = f"Sync stopped | {err}"
        finally:
            if journal is not None:
                journal.close()


class Register:
    def __init__(self, screen, journal, currency, client, sync, paused):
        self.screen = screen
        self.journal = journal
        self.currency = currency
        self.client = client
        self.sync = sync
        self.paused = paused
        self.notice = ""
        self.checked_at = 0
        self.events = {}
        self.pending = None
        self.screen.timeout(250)
        curses.set_escdelay(35)
        try:
            curses.curs_set(0)
        except curses.error:
            pass

    def put(self, row, text, attr=0, col=2):
        height, width = self.screen.getmaxyx()
        if 0 <= row < height and col < width - 1:
            self.screen.addnstr(row, col, text, width - col - 1, attr)

    def frame(self, title, footer):
        self.screen.erase()
        height, width = self.screen.getmaxyx()
        while height < 18 or width < 50:
            self.put(0, "Resize to at least 50 by 18. Esc exits.", col=0)
            if self.key() in BACK:
                raise KeyboardInterrupt
            self.screen.erase()
            height, width = self.screen.getmaxyx()
        terminal, _, store = self.journal.identity
        self.put(1, title, curses.A_BOLD)
        self.put(2, f"{store} / {terminal}", curses.A_DIM)
        self.put(height - 2, footer, curses.A_DIM)
        return height

    def key(self):
        self.screen.refresh()
        key = self.screen.getch()
        if key == curses.ERR:
            return None
        return chr(key) if 0 <= key < 128 else key

    def refresh_counts(self, force=False):
        now = time.monotonic()
        if force or now - self.checked_at >= 1:
            self.events = self.journal.status()["events"]
            self.pending = self.journal.pending_online_checkout()
            self.checked_at = now

    def run(self):
        actions = {
            "c": ("Cash checkout", lambda: self.checkout("cash")),
            "o": ("Online gift card", lambda: self.checkout("gift_card_online")),
            "r": ("Recent receipts", self.receipts),
            "s": ("Sync and activity", self.activity),
        }
        if self.journal.witness is not None:
            actions["g"] = ("Offline gift card", lambda: self.checkout("gift_card_offline"))
        while True:
            self.refresh_counts()
            height = self.frame("Cashier register", "Q Quit")
            for row, key in enumerate((key for key in "cogrs" if key in actions), start=4):
                self.put(row, f"{key.upper()}  {actions[key][0]}")
            if self.pending:
                self.put(10, "Online payment awaiting a decision. Press O to resume.", curses.A_BOLD)
            self.put(12, self.sync.status if self.sync else self.paused)
            self.put(13, f"{self.events.get('unacknowledged', 0)} queued  "
                         f"{self.events.get('pending', 0)} pending  "
                         f"{self.events.get('rejected', 0)} rejected")
            self.put(height - 4, self.notice, curses.A_BOLD)
            key = self.key()
            if isinstance(key, str):
                key = key.lower()
            if key in BACK:
                return
            if key in actions:
                try:
                    actions[key][1]()
                except (JournalError, sqlite3.Error, OSError) as err:
                    self.notice = str(err)
                self.refresh_counts(force=True)

    def checkout(self, mode):
        if mode == "gift_card_online":
            if self.client is None:
                self.notice = "Online checkout needs a ledger URL and terminal token."
                return
            pending = self.journal.pending_online_checkout()
            if pending is not None:
                self.resume(pending)
                return

        sale_id = event_id()
        fields = [("Sale in minor units", ""), ("Currency", self.currency)]
        if mode != "cash":
            fields += [
                ("Card ID" if mode == "gift_card_online" else "Allowance ID", ""),
                ("Gift amount (optional)", ""),
            ]

        def save(values):
            amount = parse_amount(values[0])
            currency = values[1].strip().upper()
            card = values[2].strip() if len(values) > 2 else None
            tender = parse_amount(values[3]) if len(values) > 3 and values[3] else None
            if card == "":
                raise JournalError("Enter the card or allowance ID.")
            if mode == "gift_card_online":
                return self.online(sale_id, amount, currency, card, tender)
            return self.journal.checkout(amount, currency, sale_id, card, tender)

        result = self.form(PAYMENT_LABELS[mode] + " checkout", fields, save, sale_id)
        if result is not None:
            self.show_result(result)

    def form(self, title, fields, save, sale_id):
        values = [value for _, value in fields]
        selected = 0
        error = ""
        while True:
            height = self.frame(title, "Tab / arrows Move     Enter Continue     Esc Back")
            self.put(4, "For USD, enter 450 for 4.50.", curses.A_DIM)
            for index, (label, _) in enumerate(fields):
                attr = curses.A_REVERSE if index == selected else 0
                self.put(6 + index, label, attr)
                value = values[index]
                space = self.screen.getmaxyx()[1] - 26
                editable = value + ("_" if selected == index else "")
                self.put(6 + index, editable[-space:] or "-", attr, col=24)
            if len(fields) > 2 and not values[3]:
                self.put(10, "Blank gift amount uses the full sale total.", curses.A_DIM)
            self.put(7 + len(fields), "Confirm payment", curses.A_REVERSE if selected == len(fields) else 0)
            self.put(height - 4, error, curses.A_BOLD)
            key = self.key()
            if key == "\x1b":
                return None
            if key in (curses.KEY_UP, curses.KEY_BTAB):
                selected = max(0, selected - 1)
            elif key in (curses.KEY_DOWN, "\t"):
                selected = min(len(fields), selected + 1)
            elif key in ENTER:
                if selected < len(fields):
                    selected += 1
                    continue
                try:
                    return save(values)
                except (JournalError, sqlite3.Error, OSError) as err:
                    pending = self.journal.pending_online_checkout()
                    if pending and pending["sale_id"] == sale_id:
                        self.notice = str(err)
                        return None
                    error = str(err)
                    selected = 0
            elif selected < len(fields):
                if key in (curses.KEY_BACKSPACE, "\x08", "\x7f"):
                    values[selected] = values[selected][:-1]
                elif key in (curses.KEY_DC, "\x15"):
                    values[selected] = ""
                elif isinstance(key, str) and key.isascii() and key.isprintable() and len(values[selected]) < 96:
                    values[selected] += key

    def online(self, sale_id, amount, currency, card, tender):
        self.frame("Authorizing online gift card...", "Keep this checkout open while authorization is pending.")
        self.screen.refresh()
        return self.journal.checkout_online(self.client, sale_id, amount, currency, card, tender)

    def resume(self, request):
        while True:
            self.frame("Resume online checkout", "Enter Resume     Esc Back")
            self.put(5, f"Sale total  {money(request['amount'], request['currency'])}")
            self.put(6, f"Gift amount  {money(request['gift_amount'], request['currency'])}")
            self.put(8, request["sale_id"])
            key = self.key()
            if key == "\x1b":
                return
            if key in ENTER:
                self.show_result(self.online(
                    request["sale_id"], request["amount"], request["currency"],
                    request["card_id"], request["gift_amount"],
                ))
                return

    def show_result(self, result):
        if result.get("status") == "declined":
            self.notice = "Payment declined | " + result.get("reason", "").replace("_", " ")
            return
        self.notice = ""
        if self.sync:
            self.sync.request()
        self.receipt(result, "Checkout saved")

    def receipt(self, receipt, title):
        while True:
            self.frame(title, "Enter or Esc Back")
            currency = receipt["currency"]
            self.put(5, money(receipt["amount"], currency), curses.A_BOLD)
            payment = receipt["payment"]
            self.put(6, PAYMENT_LABELS[payment["type"]])
            if "amount" in payment:
                self.put(7, f"Gift card  {money(payment['amount'], currency)}")
                if payment["amount"] < receipt["amount"]:
                    self.put(8, f"Cash  {money(receipt['amount'] - payment['amount'], currency)}")
            self.put(10, receipt["sale_id"])
            occurred = datetime.fromisoformat(receipt["occurred_at"]).astimezone()
            self.put(11, occurred.strftime("%Y-%m-%d %H:%M:%S %Z"), curses.A_DIM)
            if self.key() in ENTER + BACK:
                return

    def receipts(self):
        receipts = self.journal.recent_receipts()
        selected = 0
        while True:
            height = self.frame("Recent receipts", "Arrows Select     Enter Open     Esc Back")
            if not receipts:
                self.put(5, "No receipts saved yet.")
            page = height - 8
            first = max(0, selected - page + 1)
            for index, receipt in enumerate(receipts[first:first + page], start=first):
                attr = curses.A_REVERSE if index == selected else 0
                total = money(receipt["amount"], receipt["currency"])
                self.put(4 + index - first, f"{total:>14}   {receipt['sale_id']}", attr)
            key = self.key()
            if key in BACK:
                return
            if key == curses.KEY_UP:
                selected = max(0, selected - 1)
            elif key == curses.KEY_DOWN and receipts:
                selected = min(len(receipts) - 1, selected + 1)
            elif key in ENTER and receipts:
                self.receipt(receipts[selected], "Receipt")

    def activity(self):
        state = self.journal.status()
        while True:
            height = self.frame("Sync and activity", "S Sync now     Esc Back")
            self.put(4, self.sync.status if self.sync else self.paused)
            counts = state["events"]
            for row, (key, label) in enumerate(
                (("unacknowledged", "Queued"), ("pending", "Pending"), ("posted", "Posted"), ("rejected", "Rejected")),
                start=6,
            ):
                self.put(row, f"{label:<10} {counts.get(key, 0)}")
            if state["rejections"]:
                self.put(11, "Recent rejections", curses.A_BOLD)
                for row, failure in enumerate(state["rejections"][:height - 15], start=12):
                    self.put(row, f"{failure['reason']}  {failure['id']}")
            key = self.key()
            if key in BACK:
                return
            if key in ("s", "S") and self.sync:
                self.sync.request()
            if time.monotonic() - self.checked_at >= 1:
                state = self.journal.status()
                self.checked_at = time.monotonic()


def open_register(journal, path, client_factory, currency):
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        raise JournalError("The cashier screen needs an interactive terminal.")
    currency = currency.upper()
    if not re.fullmatch(r"[A-Z]{3}", currency):
        raise JournalError("Enter a three-letter default currency.")
    checkout_client = None
    sync = None
    paused = ""
    try:
        checkout_client = client_factory()
        sync = SyncWorker(client_factory(), path, journal)
    except (JournalError, OSError, ValueError) as err:
        paused = f"Sync paused | {err}"
    try:
        curses.wrapper(lambda screen: Register(screen, journal, currency, checkout_client, sync, paused).run())
    except curses.error as err:
        raise JournalError(f"Could not display the cashier screen: {err}") from err
    finally:
        if sync:
            sync.close()
