"""
Unit tests for live work-stealing (no network required).

Uses a fake `requests`-style session whose `iter_content` yields fixed-size
zero chunks with an optional per-chunk delay (to simulate a slow link), and
drives the real `_link_worker`/`_download_segment` logic against an in-memory
task backed by a temp file.
"""

import os
import queue
import sys
import tempfile
import threading
import time
import unittest
import logging

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

import linkfusion.downloader as dl_module
from linkfusion.downloader import ParallelDownloader, MIN_STEAL_REMAINING, \
    STEAL_SAFETY_MARGIN, MIN_SPLIT_REMAINDER, IDLE_POLL_INTERVAL
from linkfusion.models import LinkStatus, LinkState, DownloadChunk

MB = 1024 * 1024


class FakeResponse:
    """Mimics a 206 streamed response over a byte range."""
    status_code = 206

    def __init__(self, start: int, end: int, delay_per_chunk: float = 0.0):
        self.start = start
        self.end = end
        self._delay = delay_per_chunk

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=65536):
        pos = self.start
        while pos <= self.end:
            if self._delay:
                time.sleep(self._delay)
            yield b"\x00" * min(chunk_size, self.end - pos + 1)
            pos += chunk_size


class FakeSession:
    """Mimics the requests.Session returned by nic._make_session."""

    def __init__(self, delay_per_chunk: float = 0.0):
        self._delay = delay_per_chunk

    def get(self, url, timeout=None, headers=None, stream=None):
        start, end = headers["Range"].split("=")[1].split("-")
        return FakeResponse(int(start), int(end), self._delay)

    def close(self):
        pass


class LogCapture(logging.Handler):
    """Collects log records so we can assert steal events fired."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []
        self._lock = threading.Lock()

    def emit(self, record):
        with self._lock:
            self.records.append(record.getMessage())


# Tasks built by make_task hold a live write handle, and Windows will not let
# the temp directory go while one is open, so tearDown lets them all go.
LIVE_TASKS = []


def make_task(downloader: ParallelDownloader, save_path: str, total_size: int):
    """Build an in-memory DownloadTask the same way run() does (minus network)."""
    task = downloader.create_task("http://fake/file.bin", save_path)
    task._cancel_event = threading.Event()
    task._pause_event = threading.Event()
    task.status = "downloading"
    task.start_time = time.time()
    task._threads = []
    task.total_size = total_size
    task._supports_range = True
    task.chunks = downloader._split_into_segments(total_size)
    task._segment_queue = queue.Queue()
    for seg in task.chunks:
        task._segment_queue.put(seg)
    task._link_stats = {}
    for name in ("fast", "slow"):
        task._link_stats[name] = {
            "bytes_downloaded": 0,
            "segments_completed": 0,
            "current_speed": 0,
            "last_speed_time": time.time(),
            "last_speed_bytes": 0,
        }
    downloader._create_output_file(save_path, total_size)
    # run() opens one shared write handle for the download; assembling a task
    # by hand has to mirror that too.
    downloader._open_part_file(task)
    LIVE_TASKS.append(task)
    return task


def verify_byte_coverage(task, total_size: int):
    """Assert completed chunks exactly cover [0, total_size) with no gaps/overlaps."""
    completed = [c for c in task.chunks if c.is_complete]
    self_total = sum(c.size for c in completed)
    assert self_total == total_size, (
        f"Completed chunks total {self_total} bytes, expected {total_size}"
    )
    ordered = sorted(completed, key=lambda c: c.start_byte)
    pos = 0
    for c in ordered:
        assert c.start_byte == pos, (
            f"Gap/overlap: chunk {c.start_byte}-{c.end_byte} but expected start {pos}"
        )
        assert c.end_byte - c.start_byte + 1 == c.size
        pos = c.end_byte + 1
    assert pos == total_size, f"Coverage ended at {pos}, expected {total_size}"
    return completed


class TestWorkStealing(unittest.TestCase):

    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.save_path = os.path.join(self.tmpdir.name, "out.bin")
        self.log_capture = None

    def tearDown(self):
        if self.log_capture is not None:
            logging.getLogger("linkfusion.downloader").removeHandler(self.log_capture)
        while LIVE_TASKS:
            task = LIVE_TASKS.pop()
            task._cancel_event.set()
            handle = getattr(task, "_file", None)
            task._file = None
            if handle is not None:
                try:
                    handle.close()
                except OSError:
                    pass
        self.tmpdir.cleanup()

    def _make_downloader(self, log_capture: LogCapture):
        downloader = ParallelDownloader(
            min_steal_remaining=1 * MB,
            steal_safety_margin=64 * 1024,
            min_split_remainder=64 * 1024,
            idle_poll_interval=0.05,
            segment_size=4 * MB,
        )
        # Distinct fake IPs so the session factory can tell links apart
        downloader._find_nic_ip = lambda name: {
            "fast": "10.0.0.1", "slow": "10.0.0.2"}[name]
        dl_logger = logging.getLogger("linkfusion.downloader")
        dl_logger.setLevel(logging.INFO)  # ensure INFO steal logs reach the capture
        dl_logger.addHandler(log_capture)
        return downloader

    def test_chunk_defaults(self):
        """Task 2.1: new steal fields exist with correct defaults."""
        c = DownloadChunk(0, 100)
        self.assertIsNone(c.steal_requested_at)
        self.assertFalse(c.steal_claimed)

    def test_downloader_defaults(self):
        """Task 2.2: ParallelDownloader() no-arg instantiation has steal defaults."""
        d = ParallelDownloader()
        self.assertEqual(d.min_steal_remaining, MIN_STEAL_REMAINING)
        self.assertEqual(d.steal_safety_margin, STEAL_SAFETY_MARGIN)
        self.assertEqual(d.min_split_remainder, MIN_SPLIT_REMAINDER)
        self.assertEqual(d.idle_poll_interval, IDLE_POLL_INTERVAL)
        self.assertEqual(MIN_STEAL_REMAINING, 4 * MB)

    def test_split_no_gaps(self):
        """_split_into_segments always covers [0, total) exactly."""
        d = ParallelDownloader(segment_size=4 * MB)
        for total in (1, 4 * MB - 1, 4 * MB, 4 * MB + 1, 500 * MB, 10 * MB + 12345):
            segs = d._split_into_segments(total)
            pos = 0
            for s in segs:
                self.assertEqual(s.start_byte, pos)
                self.assertGreaterEqual(s.size, 1)
                pos = s.end_byte + 1
            self.assertEqual(pos, total)

    def test_fast_link_steals_from_slow_link(self):
        """Task 4.1: fast link ends up with more than half the bytes; byte
        coverage is exact; at least one steal was requested."""
        total = 24 * MB
        log_capture = LogCapture()
        self.log_capture = log_capture
        downloader = self._make_downloader(log_capture)

        fast_session = FakeSession(delay_per_chunk=0.0)
        slow_session = FakeSession(delay_per_chunk=0.002)

        orig_make_session = dl_module._make_session
        dl_module._make_session = lambda nic_ip: {
            "10.0.0.1": fast_session, "10.0.0.2": slow_session,
        }[nic_ip]
        try:
            task = make_task(downloader, self.save_path, total)
            initial_chunks = len(task.chunks)

            links = [
                LinkStatus(name="fast", ip_address="10.0.0.1", state=LinkState.UP),
                LinkStatus(name="slow", ip_address="10.0.0.2", state=LinkState.UP),
            ]
            threads = [
                threading.Thread(target=downloader._link_worker, args=(task, l),
                                 name=f"worker-{l.name}", daemon=True)
                for l in links
            ]
            for t in threads:
                t.start()

            # Wait for all chunks to complete
            deadline = time.time() + 120
            while time.time() < deadline:
                if all(c.is_complete for c in task.chunks):
                    break
                time.sleep(0.05)
            for t in threads:
                t.join(timeout=10)

            self.assertTrue(all(c.is_complete for c in task.chunks),
                            "Download did not finish in time")

            # 1. Exact byte coverage, no gaps/overlaps
            verify_byte_coverage(task, total)

            # 2. File on disk is full size
            self.assertEqual(os.path.getsize(self.save_path), total)

            # 3. Steal happened: extra remainder chunks were created
            self.assertGreater(len(task.chunks), initial_chunks,
                               "No steal occurred (chunk list did not grow)")
            self.assertTrue(
                any("Requesting steal" in m for m in log_capture.records),
                "No 'Requesting steal' log found")
            self.assertTrue(
                any("Steal complete" in m for m in log_capture.records),
                "No 'Steal complete' log found")

            # 4. Fast link did more than an even 50/50 split
            fast_bytes = task._link_stats["fast"]["bytes_downloaded"]
            slow_bytes = task._link_stats["slow"]["bytes_downloaded"]
            self.assertEqual(fast_bytes + slow_bytes, total)
            self.assertGreater(fast_bytes, total // 2,
                               f"Fast link only got {fast_bytes}/{total} bytes")
        finally:
            dl_module._make_session = orig_make_session

    def test_single_link_completes_and_exits(self):
        """Task 4.4: with one link, _try_steal_segment never triggers and the
        worker exits cleanly when the queue drains."""
        total = 8 * MB
        log_capture = LogCapture()
        self.log_capture = log_capture
        downloader = self._make_downloader(log_capture)

        orig_make_session = dl_module._make_session
        dl_module._make_session = lambda nic_ip: FakeSession(0.0)
        try:
            task = make_task(downloader, self.save_path, total)
            link = LinkStatus(name="fast", ip_address="10.0.0.1", state=LinkState.UP)

            t = threading.Thread(target=downloader._link_worker, args=(task, link),
                                 name="worker-fast", daemon=True)
            t.start()

            deadline = time.time() + 60
            while time.time() < deadline and not all(c.is_complete for c in task.chunks):
                time.sleep(0.05)
            t.join(timeout=10)

            self.assertTrue(all(c.is_complete for c in task.chunks))
            self.assertFalse(t.is_alive(), "Single-link worker did not exit")
            verify_byte_coverage(task, total)
            self.assertFalse(
                any("Requesting steal" in m for m in log_capture.records),
                "Steal should never trigger with a single link")
        finally:
            dl_module._make_session = orig_make_session


if __name__ == "__main__":
    unittest.main(verbosity=2)
