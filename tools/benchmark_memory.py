"""Memory measurements for benchmark tools, not production application code.

psutil exposes RSS across platforms and Windows' kernel peak working set.
POSIX per-worker peaks retain the resource.getrusage high-water mark.
Aggregate RSS is sampled across worker PIDs, not a sum of individual peaks.
"""
from __future__ import annotations

import sys
import time
from queue import Empty

import psutil

MIB = 1024 * 1024
SAMPLE_INTERVAL_SECONDS = 0.05


def mib(byte_count: int) -> float:
    return round(byte_count / MIB, 2)


def current_rss_bytes(process: psutil.Process | None = None) -> int:
    info = (process if process is not None else psutil.Process()).memory_info()
    value = info.rss
    if value <= 0:
        raise RuntimeError("RSS is unavailable for a live process")
    return value


def peak_rss_bytes() -> int:
    """OS-reported lifetime high-water mark of the current process, in bytes."""
    if sys.platform == "win32":
        # Unlike pagefile/private bytes, peak_wset measures resident memory.
        value = psutil.Process().memory_info().peak_wset
    else:
        import resource

        # ru_maxrss is bytes on macOS and KiB on Linux.
        scale = 1 if sys.platform == "darwin" else 1024
        value = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * scale)
    if value <= 0:
        raise RuntimeError("Peak RSS is unavailable")
    return value


class WorkerRssSampler:
    """Sum live workers' current RSS, recording the largest sampled sum.

    A process that exited contributes nothing to later samples. AccessDenied
    or invalid measurement is not silently interpreted as zero.
    """

    def __init__(self, pids: list[int]):
        if not pids or len(set(pids)) != len(pids):
            raise ValueError("Distinct worker PIDs are required")
        self.processes = [psutil.Process(pid) for pid in pids]
        self.peak_bytes = 0
        self.peak_worker_bytes = 0
        self.samples = 0

    def sample(self) -> int:
        total = 0
        for process in self.processes:
            try:
                if process.is_running():
                    rss = current_rss_bytes(process)
                    total += rss
                    self.peak_worker_bytes = max(self.peak_worker_bytes, rss)
            except (psutil.NoSuchProcess, psutil.ZombieProcess):
                # Exit may race with is_running()/memory_info().
                continue
            except (psutil.AccessDenied, RuntimeError):
                # An exit can race with the memory query (including an
                # inaccessible Windows handle or a zero-RSS Linux zombie).
                # Only ignore confirmed exits, never a live unreadable worker.
                try:
                    if not process.is_running() or process.status() == psutil.STATUS_ZOMBIE:
                        continue
                except (psutil.NoSuchProcess, psutil.ZombieProcess):
                    continue
                raise
        self.peak_bytes = max(self.peak_bytes, total)
        self.samples += 1
        return total


def collect_with_memory_sampling(queue, count, timeout, sampler, *, result_queue=False):
    """Keep sampling throughout worker startup, execution and result delivery."""
    deadline = time.monotonic() + timeout
    values = []
    while len(values) < count:
        sampler.sample()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("benchmark worker did not report in time")
        try:
            value = queue.get(timeout=min(remaining, SAMPLE_INTERVAL_SECONDS))
        except Empty:
            continue
        if result_queue and "error" in value:
            raise RuntimeError(value["error"])
        values.append(value)
    sampler.sample()
    return values

