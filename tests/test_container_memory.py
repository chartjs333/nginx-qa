import unittest
from tools.summarize_container_memory import summarize


class ContainerMemoryTests(unittest.TestCase):
    def test_docker_control_sequences_and_peak(self):
        result = summarize([
            '\x1b[2J\x1b[H{"Name":"pg","MemUsage":"100.2MiB / 15.61GiB"}',
            '{"Name":"redis","MemUsage":"2.5MiB / 15.61GiB"}',
            '\x1b[H{"Name":"pg","MemUsage":"1.5GiB / 15.61GiB"}',
            '{"Name":"pg","MemUsage":"120MiB / 15.61GiB"}',
            'invalid line',
            '{"unrelated":true}',
        ])
        self.assertEqual(result, {
            "pg": {"samples": 3, "peak_working_set_mib": 1536.0},
            "redis": {"samples": 1, "peak_working_set_mib": 2.5},
        })

    def test_empty_samples_are_not_reported_as_zero(self):
        self.assertEqual(summarize(["no result", "{}"]), {})
