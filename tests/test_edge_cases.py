from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from fractions import Fraction
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

from sqlite_outbox_lease import LeaseLost, SQLiteOutbox


class OutboxLeaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "outbox.sqlite3"
        self.outbox = SQLiteOutbox(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def test_expired_lease_is_fenced_from_new_owner(self):
        message_id = self.outbox.enqueue("invoice.created", b"payload", now=10)
        first = self.outbox.claim("worker", now=10, lease_seconds=5)[0]
        self.assertEqual(first.id, message_id)
        self.assertEqual(first.attempts, 1)
        self.assertEqual(self.outbox.claim("worker", now=14, lease_seconds=5), [])

        second = self.outbox.claim("worker", now=15, lease_seconds=5)[0]
        self.assertEqual(second.attempts, 2)
        self.assertNotEqual(first.lease_token, second.lease_token)
        with self.assertRaises(LeaseLost):
            self.outbox.ack(message_id, first.lease_token, now=16)
        self.outbox.ack(message_id, second.lease_token, now=16)
        self.assertEqual(self.outbox.claim("next", now=17), [])

    def test_expired_lease_cannot_be_completed_before_reclaim(self):
        message_id = self.outbox.enqueue("invoice.created", b"payload", now=10)
        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]
        expired_at = 15
        operations = {
            "ack": lambda: self.outbox.ack(message_id, message.lease_token, now=expired_at),
            "retry": lambda: self.outbox.retry(
                message_id,
                message.lease_token,
                delay_seconds=0,
                error="late retry",
                now=expired_at,
            ),
            "extend": lambda: self.outbox.extend(
                message_id, message.lease_token, lease_seconds=5, now=expired_at
            ),
        }
        for operation_name, operation in operations.items():
            with self.subTest(operation=operation_name):
                with self.assertRaises(LeaseLost):
                    operation()

        reclaimed = self.outbox.claim("next-worker", now=expired_at, lease_seconds=5)
        self.assertEqual(len(reclaimed), 1)
        self.assertEqual(reclaimed[0].id, message_id)

    def test_extend_never_shortens_an_active_lease(self):
        message_id = self.outbox.enqueue("job", b"payload", now=10)
        message = self.outbox.claim("worker", now=10, lease_seconds=20)[0]

        self.outbox.extend(message_id, message.lease_token, now=11, lease_seconds=2)
        self.assertEqual(self.outbox.claim("other", now=13), [])

        self.outbox.extend(message_id, message.lease_token, now=14, lease_seconds=25)
        self.assertEqual(self.outbox.claim("other", now=30), [])
        reclaimed = self.outbox.claim("other", now=39)
        self.assertEqual([item.id for item in reclaimed], [message_id])

    def test_concurrent_workers_claim_disjoint_rows(self):
        for index in range(10):
            self.outbox.enqueue("job", str(index).encode(), now=1)
        with ThreadPoolExecutor(max_workers=2) as pool:
            batches = list(pool.map(
                lambda worker: self.outbox.claim(worker, limit=5, now=2),
                ["worker-a", "worker-b"],
            ))
        claimed = [message.id for batch in batches for message in batch]
        self.assertEqual(len(claimed), 10)
        self.assertEqual(len(set(claimed)), 10)

    def test_retry_respects_available_at(self):
        message_id = self.outbox.enqueue("job", b"payload", now=10)
        message = self.outbox.claim("worker", now=10)[0]
        self.outbox.retry(message_id, message.lease_token, delay_seconds=5, error="busy", now=10)
        self.assertEqual(self.outbox.claim("worker-2", now=14), [])
        retried = self.outbox.claim("worker-2", now=15)[0]
        self.assertEqual(retried.attempts, 2)

    def test_enqueue_can_share_domain_transaction(self):
        connection = sqlite3.connect(self.path)
        try:
            connection.execute("BEGIN")
            self.outbox.enqueue("rolled.back", b"payload", now=1, connection=connection)
            connection.rollback()
        finally:
            connection.close()
        self.assertEqual(self.outbox.claim("worker", now=2), [])

    def test_enqueue_commits_with_domain_write_in_same_transaction(self):
        connection = sqlite3.connect(self.path)
        try:
            connection.execute("CREATE TABLE invoices (id INTEGER PRIMARY KEY, status TEXT)")
            connection.execute("BEGIN")
            connection.execute("INSERT INTO invoices(status) VALUES ('created')")
            message_id = self.outbox.enqueue(
                "invoice.created", b"payload", now=1, connection=connection
            )
            connection.commit()
        finally:
            connection.close()

        verify = sqlite3.connect(self.path)
        try:
            (invoice_count,) = verify.execute("SELECT COUNT(*) FROM invoices").fetchone()
        finally:
            verify.close()
        self.assertEqual(invoice_count, 1)
        claimed = self.outbox.claim("worker", now=2)
        self.assertEqual([message.id for message in claimed], [message_id])
        self.assertEqual(claimed[0].topic, "invoice.created")

    def test_relative_path_stays_anchored_after_chdir(self):
        original_cwd = Path.cwd()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workdir = root / "work"
            elsewhere = root / "elsewhere"
            workdir.mkdir()
            elsewhere.mkdir()
            try:
                os.chdir(workdir)
                outbox = SQLiteOutbox("data/outbox.sqlite3")
                expected_path = (workdir / "data/outbox.sqlite3").resolve()

                os.chdir(elsewhere)
                message_id = outbox.enqueue("job", b"payload", now=1)
                claimed = outbox.claim("worker", now=2)

                self.assertEqual(outbox.path, str(expected_path))
                self.assertEqual([message.id for message in claimed], [message_id])
                self.assertTrue(expected_path.exists())
                self.assertFalse((elsewhere / "data/outbox.sqlite3").exists())
            finally:
                os.chdir(original_cwd)

    def test_non_finite_time_and_lease_cannot_strand_message(self):
        with self.assertRaises(ValueError):
            self.outbox.enqueue("job", b"payload", now=float("inf"))
        message_id = self.outbox.enqueue("job", b"payload", now=10)

        for duration in (float("nan"), float("inf")):
            with self.subTest(duration=duration):
                with self.assertRaises(ValueError):
                    self.outbox.claim("worker", now=10, lease_seconds=duration)
        with self.assertRaises(ValueError):
            self.outbox.claim("worker", now=1e308, lease_seconds=1e308)

        claimed = self.outbox.claim("worker", now=10, lease_seconds=5)
        self.assertEqual([message.id for message in claimed], [message_id])

    def test_unrepresentably_large_times_raise_value_error_without_changing_lease(self):
        too_large = 10**1000
        with self.assertRaises(ValueError):
            self.outbox.enqueue("job", b"payload", now=too_large)

        message_id = self.outbox.enqueue("job", b"payload", now=10)
        with self.assertRaises(ValueError):
            self.outbox.claim("worker", now=10, lease_seconds=too_large)
        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]

        with self.assertRaises(ValueError):
            self.outbox.retry(
                message_id, message.lease_token,
                delay_seconds=too_large, error="busy", now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.extend(
                message_id, message.lease_token,
                lease_seconds=too_large, now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.extend(
                message_id, message.lease_token,
                lease_seconds=10**308, now=10**308,
            )

        reclaimed = self.outbox.claim("next-worker", now=15)
        self.assertEqual([item.id for item in reclaimed], [message_id])

    def test_integer_times_outside_sqlite_range_raise_value_error(self):
        # Finite Python ints beyond int64 cannot be bound to SQLite; they must
        # surface as the documented ValueError, not a raw OverflowError.
        with self.assertRaises(ValueError):
            self.outbox.enqueue("job", b"payload", now=2**63)
        with self.assertRaises(ValueError):
            self.outbox.enqueue("job", b"payload", now=-(2**63) - 1)

        message_id = self.outbox.enqueue("job", b"payload", now=10)
        with self.assertRaises(ValueError):
            self.outbox.claim("worker", now=10, lease_seconds=2**63)
        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]

        with self.assertRaises(ValueError):
            self.outbox.retry(
                message_id, message.lease_token,
                delay_seconds=2**63, error="busy", now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.extend(
                message_id, message.lease_token,
                lease_seconds=2**63, now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.claim("next-worker", now=2**63)

        reclaimed = self.outbox.claim("next-worker", now=15)
        self.assertEqual([item.id for item in reclaimed], [message_id])

    def test_unsupported_numeric_types_are_rejected_before_sqlite_binding(self):
        unsupported = (Decimal("1.5"), Fraction(3, 2))
        for value in unsupported:
            with self.subTest(value=value, argument="now"):
                with self.assertRaises(ValueError):
                    self.outbox.enqueue("job", b"payload", now=value)

        message_id = self.outbox.enqueue("job", b"payload", now=10)
        for value in unsupported:
            with self.subTest(value=value, argument="claim lease"):
                with self.assertRaises(ValueError):
                    self.outbox.claim("worker", now=10, lease_seconds=value)

        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]
        for value in unsupported:
            with self.subTest(value=value, argument="retry delay"):
                with self.assertRaises(ValueError):
                    self.outbox.retry(
                        message_id, message.lease_token,
                        delay_seconds=value, error="busy", now=11,
                    )
            with self.subTest(value=value, argument="lease extension"):
                with self.assertRaises(ValueError):
                    self.outbox.extend(
                        message_id, message.lease_token, lease_seconds=value, now=11,
                    )

        self.outbox.ack(message_id, message.lease_token, now=11)

    def test_invalid_arguments_are_rejected_before_touching_messages(self):
        with self.assertRaises(ValueError):
            self.outbox.enqueue("", b"payload", now=1)
        with self.assertRaises(TypeError):
            self.outbox.enqueue(123, b"payload", now=1)
        with self.assertRaises(TypeError):
            self.outbox.enqueue(b"job", b"payload", now=1)
        with self.assertRaises(TypeError):
            self.outbox.enqueue("job", "not-bytes", now=1)
        with self.assertRaises(TypeError):
            self.outbox.enqueue("job", bytearray(b"not-immutable"), now=1)
        with self.assertRaises(ValueError):
            SQLiteOutbox(":memory:")

        message_id = self.outbox.enqueue("job", b"payload", now=10)
        for limit in (0, -1, True, 1.5):
            with self.subTest(limit=limit):
                with self.assertRaises(ValueError):
                    self.outbox.claim("worker", limit=limit, now=10)
        with self.assertRaises(ValueError):
            self.outbox.claim("", now=10)

        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]
        with self.assertRaises(ValueError):
            self.outbox.retry(
                message_id, message.lease_token,
                delay_seconds=-1, error="busy", now=11,
            )
        self.outbox.ack(message_id, message.lease_token, now=11)
        self.assertEqual(self.outbox.claim("next", now=12), [])

    def test_retry_rejects_non_string_error_without_releasing_lease(self):
        message_id = self.outbox.enqueue("job", b"payload", now=10)
        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]
        for bad_error in (b"bytes-error", None, 42):
            with self.subTest(error=bad_error):
                with self.assertRaises(TypeError):
                    self.outbox.retry(
                        message_id, message.lease_token,
                        delay_seconds=0, error=bad_error, now=11,
                    )
        connection = sqlite3.connect(self.path)
        try:
            (stored_error,) = connection.execute(
                "SELECT last_error FROM outbox_messages WHERE id=?", (message_id,)
            ).fetchone()
        finally:
            connection.close()
        self.assertIsNone(stored_error)
        # The rejected calls must not have released the lease.
        self.outbox.ack(message_id, message.lease_token, now=11)
        self.assertEqual(self.outbox.claim("next", now=12), [])

    def test_retry_error_is_truncated_to_storage_limit(self):
        message_id = self.outbox.enqueue("job", b"payload", now=10)
        message = self.outbox.claim("worker", now=10)[0]
        self.outbox.retry(
            message_id, message.lease_token,
            delay_seconds=0, error="x" * 5000, now=11,
        )
        connection = sqlite3.connect(self.path)
        try:
            (stored,) = connection.execute(
                "SELECT last_error FROM outbox_messages WHERE id=?", (message_id,)
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(stored, "x" * 2000)

    def test_non_finite_retry_and_extension_leave_lease_reclaimable(self):
        message_id = self.outbox.enqueue("job", b"payload", now=10)
        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]

        with self.assertRaises(ValueError):
            self.outbox.retry(
                message_id, message.lease_token,
                delay_seconds=float("inf"), error="busy", now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.retry(
                message_id, message.lease_token,
                delay_seconds=1e308, error="busy", now=1e308,
            )
        with self.assertRaises(ValueError):
            self.outbox.extend(
                message_id, message.lease_token,
                lease_seconds=float("nan"), now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.ack(message_id, message.lease_token, now=float("nan"))

        reclaimed = self.outbox.claim("next-worker", now=15)
        self.assertEqual([item.id for item in reclaimed], [message_id])

    def test_boolean_time_values_are_rejected_without_changing_the_message(self):
        with self.assertRaises(ValueError):
            self.outbox.enqueue("job", b"payload", now=True)

        message_id = self.outbox.enqueue("job", b"payload", now=10)
        with self.assertRaises(ValueError):
            self.outbox.claim("worker", now=10, lease_seconds=True)

        message = self.outbox.claim("worker", now=10, lease_seconds=5)[0]
        with self.assertRaises(ValueError):
            self.outbox.retry(
                message_id, message.lease_token, delay_seconds=False, error="busy", now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.extend(
                message_id, message.lease_token, lease_seconds=True, now=11,
            )
        with self.assertRaises(ValueError):
            self.outbox.ack(message_id, message.lease_token, now=True)

        reclaimed = self.outbox.claim("next-worker", now=15)
        self.assertEqual([item.id for item in reclaimed], [message_id])

    def test_claim_rejects_bad_worker_id_and_oversized_limit_without_claiming(self):
        message_id = self.outbox.enqueue("job", b"payload", now=10)
        for bad_worker in (123, b"worker", None):
            with self.subTest(worker_id=bad_worker):
                with self.assertRaises(TypeError):
                    self.outbox.claim(bad_worker, now=10)
        with self.subTest(limit=2**63):
            with self.assertRaises(ValueError):
                self.outbox.claim("worker", limit=2**63, now=10)

        claimed = self.outbox.claim("worker", now=10, lease_seconds=5)
        self.assertEqual([item.id for item in claimed], [message_id])
        self.assertEqual(claimed[0].attempts, 1)


if __name__ == "__main__":
    unittest.main()
