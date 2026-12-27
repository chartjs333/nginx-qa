"""Portable and platform-specific benchmark memory contract tests."""
from __future__ import annotations

from queue import Queue
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import psutil

from tools.benchmark_memory import (
    MIB, WorkerRssSampler, collect_with_memory_sampling, current_rss_bytes, mib, peak_rss_bytes,
)


class BenchmarkMemoryTests(unittest.TestCase):
    def test_windows_peak_uses_peak_working_set_not_current_rss_or_pagefile(self):
        info = SimpleNamespace(rss=80 * MIB, peak_wset=123 * MIB, vms=900 * MIB)
        with patch.object(sys, "platform", "win32"), patch(
            "tools.benchmark_memory.psutil.Process", return_value=Mock(memory_info=lambda: info)
        ):
            self.assertEqual(current_rss_bytes(), 80 * MIB)
            self.assertEqual(peak_rss_bytes(), 123 * MIB)
            self.assertEqual(mib(peak_rss_bytes()), 123.0)

    def test_linux_and_macos_resource_units(self):
        fake_resource = SimpleNamespace(
            RUSAGE_SELF=0, getrusage=lambda _: SimpleNamespace(ru_maxrss=123456)
        )
        with patch.dict(sys.modules, {"resource": fake_resource}):
            with patch.object(sys, "platform", "linux"):
                self.assertEqual(peak_rss_bytes(), 123456 * 1024)
            with patch.object(sys, "platform", "darwin"):
                self.assertEqual(peak_rss_bytes(), 123456)

    def test_live_platform_reports_nonzero_resident_and_peak(self):
        # This invokes the actual platform API (including on Windows CI).
        memory = psutil.Process().memory_info()
        self.assertGreater(current_rss_bytes(), 0)
        self.assertGreater(peak_rss_bytes(), 0)
        if sys.platform == "win32":
            self.assertGreaterEqual(peak_rss_bytes(), memory.peak_wset)

    def test_aggregate_samples_simultaneous_rss_not_sum_of_separate_peaks(self):
        first = Mock()
        second = Mock()
        first.is_running.return_value = True
        second.is_running.return_value = True
        first.memory_info.side_effect = [
            SimpleNamespace(rss=100 * MIB),
            SimpleNamespace(rss=20 * MIB),
            psutil.NoSuchProcess(1),
        ]
        second.memory_info.side_effect = [
            SimpleNamespace(rss=20 * MIB),
            SimpleNamespace(rss=100 * MIB),
            SimpleNamespace(rss=80 * MIB),
        ]
        with patch("tools.benchmark_memory.psutil.Process", side_effect=[first, second]):
            sampler = WorkerRssSampler([1, 2])
        self.assertEqual([sampler.sample() for _ in range(3)], [120 * MIB, 120 * MIB, 80 * MIB])
        self.assertEqual(sampler.peak_bytes, 120 * MIB)
        self.assertEqual(sampler.samples, 3)

    def test_zero_rss_does_not_hide_measurement_failure(self):
        process = Mock()
        process.is_running.return_value = True
        process.memory_info.return_value = SimpleNamespace(rss=0)
        process.status.return_value = psutil.STATUS_RUNNING
        with patch("tools.benchmark_memory.psutil.Process", return_value=process):
            sampler = WorkerRssSampler([1])
        with self.assertRaisesRegex(RuntimeError, "RSS is unavailable"):
            sampler.sample()
        process.status.return_value = psutil.STATUS_ZOMBIE
        self.assertEqual(sampler.sample(), 0)

    def test_access_denied_is_not_silently_reported_as_zero(self):
        process = Mock()
        process.is_running.return_value = True
        process.memory_info.side_effect = psutil.AccessDenied(1)
        with patch("tools.benchmark_memory.psutil.Process", return_value=process):
            sampler = WorkerRssSampler([1])
        with self.assertRaises(psutil.AccessDenied):
            sampler.sample()

        # An inaccessible handle can be explained by an exit occurring
        # between is_running and memory_info, not by missing live metrics.
        process.is_running.side_effect = [True, False]
        self.assertEqual(sampler.sample(), 0)

    def test_result_collection_samples_and_shows_worker_errors(self):
        sampler = Mock()
        queue = Queue()
        queue.put({"latencies": []})
        self.assertEqual(collect_with_memory_sampling(queue, 1, 1, sampler, result_queue=True),
                         [{"latencies": []}])
        self.assertGreaterEqual(sampler.sample.call_count, 2)
        queue.put({"error": "worker failed"})
        with self.assertRaisesRegex(RuntimeError, "worker failed"):
            collect_with_memory_sampling(queue, 1, 1, sampler, result_queue=True)


if __name__ == "__main__":
    unittest.main()
