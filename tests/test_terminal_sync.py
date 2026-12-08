import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from terminal.journal import DeviceWitness, Journal, JournalError
from terminal.pos import Client
from terminal.sync import TerminalSync


class TerminalSyncTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "journal.sqlite"
        self.ledger = Mock(spec=Client)

    def open_journal(self, witness=None):
        journal = Journal(self.path, "register", "first", "shop", witness)
        self.addCleanup(journal.close)
        return journal

    def test_lost_response_retries_original_batch_after_restart(self):
        journal = self.open_journal()
        for number in range(501):
            journal.checkout(450, "USD", f"sale-{number}")

        statuses = iter(("posted", "lost", "duplicate"))

        def upload(identity, events):
            self.assertEqual(identity, ("register", "first", "shop"))
            status = next(statuses)
            if status == "lost":
                raise JournalError("response lost after commit")
            return [
                {"id": event["id"], "status": status, "original_status": "posted", "position": event["sequence"]}
                for event in events
            ]

        self.ledger.upload_events.side_effect = upload
        with self.assertRaisesRegex(JournalError, "response lost"):
            TerminalSync(journal, self.ledger).run_once()
        self.assertEqual(journal.status()["acknowledged_sequence"], 500)
        journal.close()

        reopened = self.open_journal()
        TerminalSync(reopened, self.ledger).run_once()
        first, lost, retry = (call.args[1] for call in self.ledger.upload_events.call_args_list)
        self.assertEqual(len(first), 500)
        self.assertEqual([event["id"] for event in lost], ["sale-500"])
        self.assertEqual(retry, lost)
        self.assertEqual(reopened.status()["events"], {"posted": 501})
        self.assertEqual(reopened.status()["ledger_position"], 501)

    def test_pending_outcome_is_polled_once_per_cycle_until_final(self):
        journal = self.open_journal()
        event_id = journal.reverse("not-yet-synced", 200)
        self.ledger.upload_events.side_effect = [
            [{"id": event_id, "status": "pending"}],
            [{"id": event_id, "status": "duplicate", "original_status": "pending"}],
            [{"id": event_id, "status": "duplicate", "original_status": "posted", "position": 8}],
        ]
        sync = TerminalSync(journal, self.ledger)

        sync.run_once()
        self.assertEqual(self.ledger.upload_events.call_count, 2)
        self.assertEqual(journal.status()["events"], {"pending": 1})
        self.assertEqual(journal.status()["acknowledged_sequence"], 1)

        sync.run_once()
        self.assertEqual(self.ledger.upload_events.call_count, 3)
        self.assertEqual(journal.status()["events"], {"posted": 1})
        sync.run_once()
        self.assertEqual(self.ledger.upload_events.call_count, 3)
        self.ledger.fetch_allowances.assert_not_called()

    def test_allowance_refresh_failure_preserves_prior_acknowledgement(self):
        witness = Mock(spec=DeviceWitness)
        witness.read.return_value = (0, "enrolled-witness-key")
        journal = self.open_journal(witness)
        journal.checkout(450, "USD", "cash-sale")
        self.ledger.upload_events.return_value = [{"id": "cash-sale", "status": "posted", "position": 1}]
        self.ledger.fetch_allowances.side_effect = [
            {"incarnation": "first", "device_key": "other-device-key", "allowances": [
                {"id": "grant", "card_id": "card", "currency": "USD", "amount": 500, "settled": 0},
            ]},
            {"incarnation": "first", "device_key": "enrolled-witness-key", "allowances": []},
        ]
        sync = TerminalSync(journal, self.ledger)

        with self.assertRaisesRegex(JournalError, "does not match the enrolled device"):
            sync.run_once()
        self.assertEqual(journal.status()["events"], {"posted": 1})
        sync.run_once()
        self.assertEqual([call[0] for call in self.ledger.method_calls], [
            "upload_events", "fetch_allowances", "fetch_allowances",
        ])
        self.ledger.fetch_allowances.assert_called_with("register")
        witness.advance.assert_not_called()

    def test_retry_delay_caps_and_resets(self):
        sync = TerminalSync(self.open_journal(), self.ledger)
        self.assertEqual([sync.next_delay(failed=True) for _ in range(8)], [1, 2, 4, 8, 16, 32, 60, 60])
        self.assertEqual(sync.next_delay(failed=False), 5)
        self.assertEqual(sync.next_delay(failed=True), 1)
