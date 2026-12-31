import unittest
import urllib.error

from nginx_qa.temporal_twin_llm_limits import (
    REVIEW_CALL_SECONDS, REVIEW_STAGE_SECONDS, review_context,
    transport_failure, safe_transport_failure,
)


class LocalReviewLimitsTests(unittest.TestCase):
    def test_context_preserves_full_wire_budget_and_avoids_maximum_for_small_requests(self):
        self.assertEqual(review_context(1000), 8192)
        self.assertEqual(review_context(6144), 8192)
        self.assertEqual(review_context(6145), 16384)
        self.assertEqual(review_context(14337), 32768)
        for size in range(24577):
            self.assertGreaterEqual(review_context(size), size + 2048)
        with self.assertRaises(ValueError):
            review_context(32768)

    def test_stage_budget_covers_three_sequential_socket_timeouts(self):
        self.assertGreater(REVIEW_STAGE_SECONDS, 3 * REVIEW_CALL_SECONDS)
        self.assertEqual(REVIEW_CALL_SECONDS, 300)

    def test_failure_classification_and_no_secret_export(self):
        errors = (
            (TimeoutError("private body"), "TIMEOUT", None),
            (urllib.error.URLError(TimeoutError("private body")), "TIMEOUT", None),
            (urllib.error.URLError(ConnectionRefusedError("private body")), "CONNECTION", None),
            (urllib.error.HTTPError("http://private", 503, "private body", {}, None), "HTTP", 503),
            (OSError("private body"), "NETWORK", None),
        )
        for exc, kind, status in errors:
            with self.subTest(kind=kind):
                record = transport_failure(exc, 299.9, 12000, 16384)
                self.assertEqual(record["kind"], kind)
                self.assertEqual(record["http_status"], status)
                self.assertEqual(record["elapsed_seconds"], 299)
                self.assertNotIn("private", repr(record))
                self.assertEqual(safe_transport_failure({**record, "secret": "private"}), record)
                self.assertIsNone(safe_transport_failure({**record, "request_bytes": 999999}))
                self.assertIsNone(safe_transport_failure({**record, "kind": "private"}))
