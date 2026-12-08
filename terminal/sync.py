"""Synchronize a terminal journal with the ledger."""

from terminal.journal import JournalError


class TerminalSync:
    def __init__(self, journal, ledger):
        self._journal = journal
        self._ledger = ledger
        self._backoff = 1

    def run_once(self):
        while events := self._journal.batch():
            self._upload(events)

        # Check each pending event once even if the ledger still reports it as pending.
        after = 0
        while events := self._journal.batch(pending=True, after=after):
            self._upload(events)
            after = events[-1]["sequence"]

        if self._journal.witness is not None:
            terminal, incarnation, _ = self._journal.identity
            reply = self._ledger.fetch_allowances(terminal)
            allowances = reply.get("allowances")
            if reply.get("incarnation") != incarnation or not isinstance(allowances, list):
                raise JournalError("invalid allowances response")
            self._journal.import_allowances(allowances, reply.get("device_key"))

    def _upload(self, events):
        outcomes = self._ledger.upload_events(self._journal.identity, events)
        self._journal.acknowledge(events, outcomes)

    def next_delay(self, *, failed):
        """Record the attempt outcome and return the wait in seconds."""
        if not failed:
            self._backoff = 1
            return 5
        delay = self._backoff
        self._backoff = min(delay * 2, 60)
        return delay
