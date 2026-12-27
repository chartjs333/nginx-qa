import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from tools.agent_delivery import AgentDelivery, DeliveryError


class AgentDeliveryTests(unittest.TestCase):
    def test_claim_and_report_ack_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"receipt.json"
            client=AgentDelivery(p,"http://localhost:8025/test/9000","http://localhost:8025/work/9001")
            item={"id":"stable","message":"task","delivery":{"receipt":"private"}}
            with patch("tools.agent_delivery.request_json",return_value=item) as call:
                self.assertEqual(client.claim(),{"id":"stable","message":"task"})
                self.assertIn("lease_seconds=300",call.call_args.args[0])
            self.assertEqual(json.loads(p.read_text())["item"],item)
            with self.assertRaises(DeliveryError):
                client.claim()
            with patch("tools.agent_delivery.request_json",side_effect=[{"status":"queued"},HTTPError("",503,"",{},None)]) as call:
                with self.assertRaises(HTTPError):
                    client.complete_report("done")
                self.assertEqual(call.call_count,2)
            self.assertTrue(p.exists())
            with patch("tools.agent_delivery.request_json",return_value={"status":"acked"}) as call:
                client.complete_report("done")
                self.assertEqual(call.call_count,1)
                self.assertTrue(call.call_args.args[0].endswith("/ack"))
                self.assertEqual(call.call_args.args[2],{"id":"stable","receipt":"private"})
            self.assertFalse(p.exists())

    def test_ambiguous_result_not_reposted(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"receipt.json"
            client=AgentDelivery(p,"https://example.test/test/9000","https://example.test/work/9001")
            with patch("tools.agent_delivery.request_json",return_value={"id":"one","delivery":{"receipt":"private"}}):
                client.claim()
            with patch("tools.agent_delivery.request_json",side_effect=OSError("connection lost")):
                with self.assertRaises(OSError):
                    client.complete_report("done")
            with patch("tools.agent_delivery.request_json") as call:
                with self.assertRaises(DeliveryError):
                    client.complete_report("done")
                call.assert_not_called()
            self.assertTrue(p.exists())

    def test_destructive_and_remote_plaintext_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            for url in ("http://localhost:8025/test","http://example.test/test/9000"):
                with self.assertRaises(DeliveryError):
                    AgentDelivery(Path(tmp)/"state",url)
