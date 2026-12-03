"""Peak resident memory sampling for performance measurements (process RSS, includes Polars' native memory)."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

import psutil


@dataclass
class Measure:
    seconds: float = 0.0
    peak_mb: float = 0.0
    start_mb: float = 0.0


@contextmanager
def measure(interval: float = 0.05) -> Iterator[Measure]:
    proc = psutil.Process()
    m = Measure(start_mb=proc.memory_info().rss / 2**20)
    m.peak_mb = m.start_mb
    stop = threading.Event()

    def sample() -> None:
        while not stop.is_set():
            m.peak_mb = max(m.peak_mb, proc.memory_info().rss / 2**20)
            time.sleep(interval)

    t = threading.Thread(target=sample, daemon=True)
    t.start()
    t0 = time.perf_counter()
    try:
        yield m
    finally:
        m.seconds = time.perf_counter() - t0
        stop.set()
        t.join()
        m.peak_mb = max(m.peak_mb, proc.memory_info().rss / 2**20)
