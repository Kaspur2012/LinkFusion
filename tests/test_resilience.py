"""
Resilience regression tests — no network, no admin rights, no real NICs.

Every test here pins down a failure mode that used to hang the app, spin the
CPU, corrupt a file or leak a thread/socket. They are deliberately offline:
`_make_session` is replaced with a scripted stand-in, so the code under test is
the real `_link_worker` / `_download_segment` / `_track_progress` logic.

Run:  python tests\\test_resilience.py
"""

import logging
import os
import queue
import socket
import sys
import threading
import time
import types
import unittest
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

import requests

import linkfusion.downloader as dl_module
from linkfusion.downloader import (
    ParallelDownloader,
    PermanentDownloadError,
    TransientDownloadError,
    PART_SUFFIX,
    LINK_DOWNLOADING,
    LINK_PARKED,
    classify_error,
)
from linkfusion.models import LinkStatus, LinkState
import linkfusion.health as health_module
from linkfusion.health import HealthMonitor, HealthChecker
from linkfusion.balancer import LoadBalancer, SOCKS5Proxy, FlowRule, HANDSHAKE_TIMEOUT, IDLE_TIMEOUT

logging.getLogger("linkfusion").setLevel(logging.CRITICAL)

MB = 1024 * 1024


# --------------------------------------------------------------------------- #
# Test doubles
# --------------------------------------------------------------------------- #

class FakeMonitor:
    """Stand-in for HealthMonitor whose link set can be flipped mid-test."""

    def __init__(self, links):
        self.links = {link.name: link for link in links}

    def get_links(self):
        return dict(self.links)

    def get_usable_links(self):
        return [link for link in self.links.values() if link.is_usable]

    def flip(self, name, state, ip=None):
        """Simulate a disconnect (DOWN) or a reconnect (UP, possibly new IP)."""
        link = self.links[name]
        link.state = state
        if ip is not None:
            link.ip_address = ip


class BodyResponse:
    """Mimics a streamed 206 response for one byte range."""

    def __init__(self, rng, start, end, cls):
        self.rng, self.start, self.end, self.cls = rng, start, end, cls
        self.status_code = cls.status_code

    def raise_for_status(self):
        if self.status_code != 206:
            resp = types.SimpleNamespace(status_code=self.status_code)
            raise requests.exceptions.HTTPError(f"HTTP {self.status_code}", response=resp)

    def iter_content(self, chunk_size=65536):
        pos, blocks = self.start, 0
        try:
            while pos <= self.end:
                if self.cls.delay:
                    time.sleep(self.cls.delay)
                if (self.cls.stalled and blocks >= self.cls.stall_after
                        and not self.cls.release.is_set()):
                    # Behave like a server that stops answering mid-body
                    self.cls.release.wait(timeout=30)
                    raise ConnectionError("stalled connection")
                n = min(chunk_size, self.end - pos + 1)
                pos += n
                blocks += 1
                yield b"\x00" * n
        finally:
            with RangeSession.lk:
                RangeSession.inflight[self.rng] -= 1


class RangeSession:
    """requests.Session stand-in, driven through class attributes."""

    gets = 0                       # total GETs attempted
    delay = 0.0                    # seconds per 64 KB block
    status_code = 206
    fail_hook = None               # callable() -> Exception | None
    stalled = False                # stop answering mid-body
    stall_after = 1                # blocks to serve before stalling
    release = threading.Event()    # set to unblock stalled generators
    inflight = {}                  # byte-range -> concurrent transfers
    max_inflight = {}              # byte-range -> worst observed overlap
    ips_used = []                  # source addresses we were bound to
    lk = threading.Lock()

    @classmethod
    def reset(cls):
        cls.gets = 0
        cls.delay = 0.0
        cls.status_code = 206
        cls.fail_hook = None
        cls.stalled = False
        cls.stall_after = 1
        cls.release = threading.Event()
        cls.inflight = {}
        cls.max_inflight = {}
        cls.ips_used = []

    @classmethod
    def make(cls, ip):
        """Factory for nic._make_session: records which address was bound."""
        with cls.lk:
            cls.ips_used.append(ip)
        return cls()

    @classmethod
    def overlap(cls, rng=None):
        """Highest number of simultaneous transfers seen (of one range, or any)."""
        pool = cls.max_inflight if rng is None else {rng: cls.max_inflight.get(rng, 0)}
        return max(pool.values()) if pool else 0

    def get(self, url, timeout=None, headers=None, stream=None):
        cls = type(self)
        rng = headers["Range"]
        exc = cls.fail_hook() if cls.fail_hook else None
        with cls.lk:
            cls.gets += 1
            if exc is not None:
                raise exc          # died before a body existed: nothing to close
            cls.inflight[rng] = cls.inflight.get(rng, 0) + 1
            cls.max_inflight[rng] = max(cls.max_inflight.get(rng, 0), cls.inflight[rng])
        start, end = (int(x) for x in rng.split("=")[1].split("-"))
        return BodyResponse(rng, start, end, cls)

    def close(self):
        pass


def connection_error():
    return ConnectionError("connection reset by peer")


# --------------------------------------------------------------------------- #
# Shared scaffolding
# --------------------------------------------------------------------------- #

class DownloaderTestCase(unittest.TestCase):
    """Builds tasks in the shape `_run_inner` builds them, and starts workers."""

    def setUp(self):
        self._saved_session = dl_module._make_session
        self._saved_poll = dl_module.LINK_POLL_INTERVAL
        dl_module.LINK_POLL_INTERVAL = 0.1
        RangeSession.reset()
        dl_module._make_session = RangeSession.make
        self.tmp = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "_resilience_tmp.bin")
        self.ips = {}
        self.tasks = []

    def tearDown(self):
        for task in self.tasks:
            try:
                task._cancel_event.set()
            except Exception:
                pass
            for t in list(getattr(task, "_threads", [])):
                t.join(timeout=2)
            # Let go of the shared write handle: while it is open the temp file
            # is locked and the next test cannot truncate it.
            handle = getattr(task, "_file", None)
            task._file = None
            if handle is not None:
                try:
                    handle.close()
                except OSError:
                    pass
        RangeSession.release.set()
        RangeSession.reset()
        dl_module._make_session = self._saved_session
        dl_module.LINK_POLL_INTERVAL = self._saved_poll
        for path in (self.tmp, self.tmp + PART_SUFFIX):
            if os.path.exists(path):
                try:
                    os.remove(path)
                except OSError:
                    pass

    # -- helpers ---------------------------------------------------------- #

    def make_dl(self, monitor=None, **kwargs):
        kwargs.setdefault("segment_size", 1 * MB)
        kwargs.setdefault("idle_poll_interval", 0.1)
        kwargs.setdefault("max_retries", 1)      # keep failure paths quick
        dl = ParallelDownloader(health_monitor=monitor, **kwargs)
        dl._find_nic_ip = lambda name: self.ips.get(name)
        return dl

    def make_links(self, *specs):
        """specs: ("L1", "10.0.0.1") pairs."""
        links = []
        for name, ip in specs:
            self.ips[name] = ip
            links.append(LinkStatus(name=name, ip_address=ip, state=LinkState.UP))
        return links

    def make_task(self, dl, total, link_names, use_part_file=True):
        task = dl.create_task("http://fake.test/f.bin", self.tmp)
        task._cancel_event = threading.Event()
        task._pause_event = threading.Event()
        task._threads = []
        task._workers = {}
        task._active_sessions = []
        task._link_stats = {name: dl._new_link_stats() for name in link_names}
        task.status = "downloading"
        task.start_time = time.time()
        task.total_size = total
        task._supports_range = True
        task._fatal_error = None
        task._finalized = False
        task._part_path = self.tmp + PART_SUFFIX if use_part_file else None
        task._last_byte_ts = task._last_usable_ts = time.time()
        task.chunks = dl._split_into_segments(total)
        task._segment_queue = queue.Queue()
        for segment in task.chunks:
            task._segment_queue.put(segment)
        dl._create_output_file(task.write_path, total)
        # run() opens one shared write handle for the download; assembling a
        # task by hand has to mirror that too.
        dl._open_part_file(task)
        self.tasks.append(task)
        return task

    def start_workers(self, dl, task, links, tracker=True):
        for link in links:
            task._workers[link.name] = dl._spawn_worker(task, link)
        if tracker:
            t = threading.Thread(target=dl._track_progress, args=(task, links),
                                 daemon=True, name="progress-tracker")
            t.start()
            task._threads.append(t)

    def wait_for(self, predicate, timeout=15.0, message="condition"):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return False

    def assert_eventually(self, predicate, message, timeout=15.0):
        if not self.wait_for(predicate, timeout):
            self.fail(f"{message} (timed out after {timeout:.0f}s)")

    def assert_workers_stopped(self, task, timeout=5.0):
        """A terminal task must release every worker thread promptly."""
        alive = [name for name, w in task._workers.items() if w.is_alive()]
        if self.wait_for(lambda: not any(w.is_alive() for w in task._workers.values()),
                         timeout):
            return
        for name, worker in task._workers.items():
            if worker.is_alive():
                self.fail(f"worker {name} outlived the terminal state "
                          f"(threads still up: {alive})")


# --------------------------------------------------------------------------- #
# 1. Termination: a worker must always reach a terminal state
# --------------------------------------------------------------------------- #

class TerminationTest(DownloaderTestCase):

    def test_permanently_failing_segment_terminates(self):
        """A segment that can never succeed must fail the task, not hang it.

        Before the fix the worker retried forever: status stayed 'downloading',
        no callback ever fired and the thread never exited.
        """
        RangeSession.fail_hook = connection_error
        dl = self.make_dl(max_retries=2)
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 1 * MB, ["L1"])
        errors = []
        completed = []
        dl.on_error(lambda t, e: errors.append(e))
        dl.on_complete(lambda t: completed.append(t))

        self.start_workers(dl, task, links)

        self.assert_eventually(lambda: task.status == "failed",
                               "task never reached a terminal state")
        self.assertTrue(errors, "on_error never fired")
        self.assertFalse(completed, "on_complete fired for a failed download")
        self.assertEqual(sum(1 for c in task.chunks if c.is_failed), len(task.chunks))
        self.assert_workers_stopped(task)
        # Bounded work: at most (user retries) x (segment cycles) requests
        self.assertLessEqual(
            RangeSession.gets,
            len(task.chunks) * (dl.max_segment_cycles + 1) * dl.max_retries,
            "requests were not bounded by the retry/cycle budget")

    def test_permanent_http_error_fails_whole_task_immediately(self):
        """A 404 is not a network hiccup: fail once, report, stop hammering."""
        RangeSession.status_code = 404
        dl = self.make_dl(max_retries=5)
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 10 * MB, ["L1"])       # 10 segments
        errors = []
        dl.on_error(lambda t, e: errors.append(e))

        self.start_workers(dl, task, links)

        self.assert_eventually(lambda: task.status == "failed",
                               "404 did not fail the task", timeout=8)
        self.assertTrue(task._fatal_error, "fatal error was not recorded")
        self.assertTrue(errors)
        # Every worker should have stopped rather than each retrying its segment
        self.assertTrue(self.wait_for(
            lambda: all(not w.is_alive() for w in task._workers.values()), 5))
        self.assertLess(RangeSession.gets, len(task.chunks),
                        "workers kept requesting a file the server rejects")

    def test_zero_retries_still_attempts_and_terminates(self):
        """The Settings spinbox allows 'Max Retries = 0'.

        That used to mean 'never attempt the request' and the worker spun at
        hundreds of thousands of iterations per second without a single GET.
        """
        RangeSession.fail_hook = connection_error
        dl = self.make_dl(max_retries=0)
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 1 * MB, ["L1"])

        self.start_workers(dl, task, links)

        self.assert_eventually(lambda: task.status == "failed",
                               "task with max_retries=0 never terminated", timeout=10)
        self.assertGreaterEqual(RangeSession.gets, 1,
                                "max_retries=0 attempted no request at all")
        self.assertLessEqual(RangeSession.gets, dl.max_segment_cycles + 1)

    def test_unknown_errors_are_bounded(self):
        """An unrecognised exception is treated as transient but still ends."""
        RangeSession.fail_hook = lambda: RuntimeError("totally unexpected")
        dl = self.make_dl()
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 1 * MB, ["L1"])

        self.start_workers(dl, task, links)

        self.assert_eventually(lambda: task.status == "failed",
                               "unknown error did not terminate", timeout=12)
        self.assertLessEqual(RangeSession.gets, dl.max_segment_cycles + 1)


# --------------------------------------------------------------------------- #
# 2. Connection resilience: drop, park, reconnect, keep going
# --------------------------------------------------------------------------- #

class ReconnectTest(DownloaderTestCase):

    def test_download_survives_drop_and_reconnect(self):
        """The headline case: the link dies mid-download and comes back later.

        The worker must stop hammering the dead link (park), keep the task
        alive, and finish when the link returns — here with a *different* IP,
        because that is what a redial usually means.
        """
        links = self.make_links(("L1", "10.0.0.1"))
        monitor = FakeMonitor(links)
        dl = self.make_dl(monitor=monitor, reconnect_patience=30.0, stall_timeout=30.0)
        task = self.make_task(dl, 2 * MB, ["L1"])
        completed = []
        dl.on_complete(lambda t: completed.append(t))

        RangeSession.delay = 0.02          # ~0.3s per 1 MB segment
        self.start_workers(dl, task, links)

        # Let the first segment get underway, then pull the plug
        self.assert_eventually(lambda: RangeSession.gets >= 1,
                               "no request ever reached the fake server", timeout=5)
        monitor.flip("L1", LinkState.DOWN)
        RangeSession.fail_hook = connection_error

        gets_at_drop = RangeSession.gets
        time.sleep(1.0)
        self.assertEqual(RangeSession.gets, gets_at_drop,
                         "worker kept hammering a link the monitor says is down")
        self.assertEqual(task.status, "downloading",
                         "task gave up on a link that may come back")
        self.assertTrue(task._workers["L1"].is_alive(),
                        "worker exited instead of parking")

        # Reconnect — new address, as after a redial
        monitor.flip("L1", LinkState.UP, ip="10.9.9.9")
        self.ips["L1"] = "10.9.9.9"
        RangeSession.fail_hook = None

        self.assert_eventually(lambda: task.status == "complete",
                               "download did not resume after reconnect", timeout=25)
        self.assertTrue(completed)
        self.assertEqual(task.total_downloaded, 2 * MB)
        self.assertFalse(os.path.exists(task.write_path),
                         ".part sidecar was left behind")
        self.assertEqual(os.path.getsize(self.tmp), 2 * MB)
        # The worker re-resolved its source address instead of reusing the
        # address it had when the download started
        self.assertIn("10.0.0.1", RangeSession.ips_used)
        self.assertIn("10.9.9.9", RangeSession.ips_used,
                      "worker kept using the address it started with")

    def test_a_dropped_link_reports_itself_parked(self):
        """The per-link row is what the download panel reads.

        It used to be inferred from 'this link finished a segment once', so a
        link that had been gone for two minutes still read active. The worker
        now publishes its own state as it parks, and stops being billed.
        """
        links = self.make_links(("L1", "10.0.0.1"), ("L2", "10.0.0.2"))
        monitor = FakeMonitor(links)
        dl = self.make_dl(monitor=monitor, reconnect_patience=30.0, stall_timeout=30.0)
        task = self.make_task(dl, 4 * MB, ["L1", "L2"])

        RangeSession.delay = 0.02
        self.start_workers(dl, task, links)
        self.assert_eventually(
            lambda: (task._link_stats["L1"]["state"] == LINK_DOWNLOADING
                     and task._link_stats["L2"]["state"] == LINK_DOWNLOADING),
            "no link ever reported itself downloading", timeout=10)

        monitor.flip("L1", LinkState.DOWN)
        self.assert_eventually(lambda: task._link_stats["L1"]["state"] == LINK_PARKED,
                               "a downed link did not report itself parked", timeout=8)

        settled = task._link_stats["L1"]["bytes_downloaded"]
        time.sleep(0.5)
        self.assertEqual(task._link_stats["L1"]["bytes_downloaded"], settled,
                         "a parked link kept being credited with bytes")

    def test_parked_worker_gives_up_after_patience(self):
        """Parking is not infinite: a link that never returns fails the task."""
        links = self.make_links(("L1", "10.0.0.1"))
        monitor = FakeMonitor(links)
        dl = self.make_dl(monitor=monitor, reconnect_patience=1.0, stall_timeout=30.0)
        task = self.make_task(dl, 1 * MB, ["L1"])
        errors = []
        dl.on_error(lambda t, e: errors.append(e))

        RangeSession.fail_hook = connection_error
        self.start_workers(dl, task, links)
        monitor.flip("L1", LinkState.DOWN)

        self.assert_eventually(lambda: task.status == "failed",
                               "task waited forever for a dead link", timeout=12)
        self.assertTrue(errors)
        self.assert_workers_stopped(task)

    def test_returning_link_is_adopted_mid_download(self):
        """Capacity that comes back during a download must be put to work.

        Returning links used to be ignored until the next download.
        """
        links = self.make_links(("L1", "10.0.0.1"), ("L2", "10.0.0.2"))
        monitor = FakeMonitor([links[0]])          # L2 is not there yet
        dl = self.make_dl(monitor=monitor, reconnect_patience=30.0, stall_timeout=30.0)
        task = self.make_task(dl, 3 * MB, ["L1", "L2"])
        completed = []
        dl.on_complete(lambda t: completed.append(t))

        RangeSession.delay = 0.02
        self.start_workers(dl, task, [links[0]])
        self.assert_eventually(lambda: RangeSession.gets >= 1,
                               "worker did not start", timeout=5)

        # The second connection comes up while the download is running
        monitor.links["L2"] = links[1]
        monitor.flip("L2", LinkState.UP)

        self.assert_eventually(lambda: "L2" in task._workers,
                               "reappearing link never got a worker", timeout=8)
        self.assert_eventually(lambda: task.status == "complete",
                               "download did not finish", timeout=25)
        self.assertEqual(task.total_downloaded, 3 * MB)
        self.assertEqual(sum(c.downloaded_bytes for c in task.chunks if c.is_complete),
                         3 * MB, "byte coverage is not exact")
        self.assertGreater(task._link_stats["L2"]["bytes_downloaded"], 0,
                           "adopted link downloaded nothing")

    def test_short_body_is_retried_not_trusted(self):
        """A server that sends fewer bytes than asked for is a transient error."""
        links = self.make_links(("L1", "10.0.0.1"))
        dl = self.make_dl(max_retries=3)
        task = self.make_task(dl, 1 * MB, ["L1"])

        # First attempt serves half the range, second attempt serves it all
        state = {"calls": 0}

        def half_then_whole():
            state["calls"] += 1
            return None

        RangeSession.fail_hook = half_then_whole
        original = RangeSession.get

        def truncated(self, url, timeout=None, headers=None, stream=None):
            resp = original(self, url, timeout=timeout, headers=headers, stream=stream)
            if state["calls"] == 1:
                resp.end = resp.start + (resp.end - resp.start) // 2
            return resp

        RangeSession.get = truncated
        try:
            self.start_workers(dl, task, links)
            self.assert_eventually(lambda: task.status in ("complete", "failed"),
                                   "short body left the task undecided", timeout=15)
        finally:
            RangeSession.get = original

        self.assertEqual(task.status, "complete",
                         "a truncated response was accepted as a complete segment")


# --------------------------------------------------------------------------- #
# 2b. What each link's row says while the download is running
# --------------------------------------------------------------------------- #

class LinkReportingTest(DownloaderTestCase):

    def test_a_link_is_credited_before_its_segment_finishes(self):
        """Bytes used to reach the row only when the whole segment did.

        On a 16 MB segment that is tens of seconds of a panel showing nothing,
        and a link that dies mid-segment freezes at the speed it died at.
        """
        links = self.make_links(("L1", "10.0.0.1"))
        monitor = FakeMonitor(links)
        dl = self.make_dl(monitor=monitor, segment_size=4 * MB,
                          reconnect_patience=30.0, stall_timeout=60.0)
        task = self.make_task(dl, 4 * MB, ["L1"])
        self.assertEqual(len(task.chunks), 1, "expected one 4 MB segment")

        # Serve just past the credit threshold, then stop answering: the worker
        # is genuinely blocked mid-body, which is what this is about.
        RangeSession.delay = 0.01
        RangeSession.stalled = True
        RangeSession.stall_after = dl_module.LINK_BYTE_CREDIT // 65536 + 1

        self.start_workers(dl, task, links)
        try:
            self.assert_eventually(
                lambda: (task._link_stats["L1"]["bytes_downloaded"]
                         >= dl_module.LINK_BYTE_CREDIT),
                "the link reported nothing while its segment was still running",
                timeout=10)
            stats = task._link_stats["L1"]
            self.assertEqual(task.chunks[0].status, "downloading",
                             "the segment had already ended; nothing was proven")
            self.assertEqual(stats["segments_completed"], 0)
            self.assertLess(stats["bytes_downloaded"], 4 * MB,
                            "the whole segment was billed in one go after all")
        finally:
            RangeSession.stalled = False
            RangeSession.release.set()

    def test_a_refetched_range_is_not_billed_twice(self):
        """A retry pulls the same territory again; the row must not double it."""
        dl = self.make_dl(segment_size=4 * MB)
        task = self.make_task(dl, 4 * MB, ["L1"])
        seg = task.chunks[0]

        dl._bill_bytes(task, "L1", seg, 1 * MB)     # first attempt got this far
        dl._bill_bytes(task, "L1", seg, 1 * MB)     # the retry refetches it
        dl._bill_bytes(task, "L1", seg, 9 * MB)     # and more than the range owes

        self.assertEqual(task._link_stats["L1"]["bytes_downloaded"], 4 * MB,
                         "a link was billed more than the range it covers")

    def test_a_burst_is_not_stated_as_an_impossible_speed(self):
        """Credits land per megabyte, so four of them can land in a millisecond.

        Bytes should show immediately; a speed should not be quoted over a
        span too short to mean anything, which is how a row came to advertise
        17 MB/s on a 2 MB/s connection.
        """
        dl = self.make_dl(segment_size=8 * MB)
        task = self.make_task(dl, 8 * MB, ["L1"])
        seg = task.chunks[0]

        for _ in range(4):
            dl._bill_bytes(task, "L1", seg, 1 * MB)     # all within milliseconds

        stats = task._link_stats["L1"]
        self.assertEqual(stats["bytes_downloaded"], 4 * MB,
                         "the bytes themselves were held back with the speed")
        self.assertEqual(stats["current_speed"], 0,
                         "a speed was quoted over a window too short to mean it")

        stats["last_speed_time"] -= dl_module.LINK_SPEED_WINDOW   # a second passes
        dl._bill_bytes(task, "L1", seg, 1 * MB)

        self.assertAlmostEqual(task._link_stats["L1"]["current_speed"], 5 * MB,
                               delta=0.1 * MB,
                               msg="the speed did not catch up over a real span")

    def test_a_link_adopted_mid_download_gets_a_row(self):
        """A connection that appears after the download started has to count."""
        dl = self.make_dl()
        task = self.make_task(dl, 1 * MB, ["L1"])
        late = LinkStatus(name="L2", ip_address="10.0.0.2", state=LinkState.UP)

        dl._spawn_worker(task, late)      # as _adopt_returning_links does
        try:
            self.assertIn("L2", task._link_stats,
                          "an adopted link had nowhere for its bytes to go")
            dl._credit_bytes(task, "L2", 1024)
            self.assertEqual(task._link_stats["L2"]["bytes_downloaded"], 1024)
        finally:
            task._cancel_event.set()


# --------------------------------------------------------------------------- #
# 3. Pause / resume must not duplicate or corrupt work
# --------------------------------------------------------------------------- #

class PauseResumeTest(DownloaderTestCase):

    def test_resume_does_not_fetch_the_same_range_twice(self):
        """Pause + Resume mid-flight must not hand a segment to two workers.

        `resume()` used to reset every segment back to pending, so a segment
        already in flight was downloaded twice at the same time.
        """
        links = self.make_links(("L1", "10.0.0.1"), ("L2", "10.0.0.2"))
        dl = self.make_dl(max_retries=3)
        task = self.make_task(dl, 2 * MB, ["L1", "L2"])
        completed = []
        dl.on_complete(lambda t: completed.append(t))

        RangeSession.delay = 0.25          # a 1 MB segment takes ~4s
        self.start_workers(dl, task, links)
        self.assert_eventually(lambda: RangeSession.gets >= 1,
                               "no segment started", timeout=5)

        self.assertTrue(dl.pause(task))
        self.assert_eventually(lambda: task.status == "paused", "pause not recorded")
        time.sleep(0.4)
        self.assertTrue(dl.resume(task))

        self.assert_eventually(lambda: task.status == "complete",
                               "download did not finish after resume", timeout=30)
        self.assertEqual(RangeSession.overlap(), 1,
                         "the same byte range was downloaded twice at once")
        self.assertEqual(task.total_downloaded, 2 * MB)
        self.assertEqual(os.path.getsize(self.tmp), 2 * MB)
        # Exactly one successful fetch per segment, plus at most the one the
        # pause cut short (which is re-taken as a smaller, different range).
        self.assertLessEqual(RangeSession.gets, len(task.chunks) + 2)

    def test_pause_and_resume_are_guarded(self):
        """Only a downloading task can be paused; only a paused one resumed."""
        dl = self.make_dl()
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 1 * MB, ["L1"])

        task.status = "complete"
        self.assertFalse(dl.pause(task), "a finished download was 'paused'")
        task.status = "downloading"
        self.assertFalse(dl.resume(task), "a download that was never paused resumed")

    def test_pause_after_cancel_is_refused(self):
        """Cancel sets status 'cancelled'; a later Pause must not undo that."""
        RangeSession.delay = 0.25
        dl = self.make_dl()
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 1 * MB, ["L1"])
        self.start_workers(dl, task, links, tracker=False)
        self.assert_eventually(lambda: RangeSession.gets >= 1, "worker did not start",
                               timeout=5)

        dl.cancel(task, delete_file=True)
        self.assertFalse(dl.pause(task), "pause accepted on a cancelled download")
        self.assertFalse(task._pause_event.is_set(),
                         "pause event was set by a cancelled task")
        self.assertFalse(os.path.exists(self.tmp), "cancelled partial file survived")
        self.assertFalse(os.path.exists(self.tmp + PART_SUFFIX),
                         "cancelled .part sidecar survived")

    def test_partial_file_is_a_sidecar_and_is_renamed_on_success(self):
        """The destination name must not exist until the bytes are all there."""
        dl = self.make_dl()
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 1 * MB, ["L1"])
        RangeSession.fail_hook = connection_error

        self.start_workers(dl, task, links, tracker=False)
        self.assert_eventually(lambda: any(c.is_failed for c in task.chunks),
                               "segment never failed", timeout=10)
        self.assertTrue(os.path.exists(self.tmp + PART_SUFFIX),
                        "writes went straight to the destination name")
        self.assertFalse(os.path.exists(self.tmp),
                         "destination appeared even though the download failed")

        dl._finalize_file(task)
        self.assertFalse(os.path.exists(self.tmp + PART_SUFFIX))
        self.assertTrue(os.path.exists(self.tmp))
        self.assertTrue(task._finalized)


# --------------------------------------------------------------------------- #
# 4. Stalls
# --------------------------------------------------------------------------- #

class StallTest(DownloaderTestCase):

    def test_server_that_stops_talking_is_aborted(self):
        """A connection that delivers a little and then freezes must time out."""
        dl = self.make_dl(stall_timeout=1.0, reconnect_patience=30.0)
        links = self.make_links(("L1", "10.0.0.1"))
        task = self.make_task(dl, 1 * MB, ["L1"])
        errors = []
        dl.on_error(lambda t, e: errors.append(e))

        RangeSession.stalled = True
        self.start_workers(dl, task, links)

        self.assert_eventually(lambda: task.status == "failed",
                               "a stalled server hung the download", timeout=15)
        self.assertTrue(errors)
        self.assertIn("No progress", str(errors[0]))


# --------------------------------------------------------------------------- #
# 5. Error classification
# --------------------------------------------------------------------------- #

class ErrorClassificationTest(unittest.TestCase):

    def _http(self, status):
        return requests.exceptions.HTTPError(
            f"status {status}", response=types.SimpleNamespace(status_code=status))

    def test_permanent_and_transient(self):
        self.assertEqual(classify_error(self._http(404)), "permanent")
        self.assertEqual(classify_error(self._http(403)), "permanent")
        self.assertEqual(classify_error(self._http(500)), "transient")
        self.assertEqual(classify_error(self._http(503)), "transient")
        self.assertEqual(classify_error(self._http(429)), "transient")
        self.assertEqual(classify_error(self._http(408)), "transient")
        self.assertEqual(classify_error(ConnectionResetError("boom")), "transient")
        self.assertEqual(classify_error(TimeoutError("slow")), "transient")
        self.assertEqual(classify_error(PermanentDownloadError("nope")), "permanent")
        self.assertEqual(classify_error(TransientDownloadError("later")), "transient")
        # Unknown is treated as transient, but bounded elsewhere
        self.assertEqual(classify_error(RuntimeError("mystery")), "transient")

    def test_downloader_never_gets_zero_retries(self):
        dl = ParallelDownloader(max_retries=0)
        self.assertGreaterEqual(dl.max_retries, 1)


# --------------------------------------------------------------------------- #
# 6. Health monitor: must not die, must not lie
# --------------------------------------------------------------------------- #

class ExplodingMonitor(HealthMonitor):
    """Health monitor whose cycle raises, to prove the loop survives."""

    def __init__(self, failures=2):
        super().__init__(check_interval=0.5, throughput_interval=3600)
        self.failures_left = failures
        self.explosions = 0

    def discover_and_init(self):
        self._links["L1"] = LinkStatus(name="L1", ip_address="10.0.0.1",
                                       state=LinkState.UP)
        self._latency_history["L1"] = deque(maxlen=self.history_size)
        self._throughput_history["L1"] = deque(maxlen=self.history_size)
        self._ping_history["L1"] = deque(maxlen=30)

    def _dispatch_throughput_probes(self, links):
        pass          # keep this test off the network

    def _check_links_concurrent(self, links):
        if self.failures_left > 0:
            self.failures_left -= 1
            self.explosions += 1
            raise RuntimeError("simulated ping-cycle explosion")


class HealthMonitorTest(unittest.TestCase):

    def setUp(self):
        self._saved_session = health_module._make_session

    def tearDown(self):
        health_module._make_session = self._saved_session

    def test_monitor_loop_survives_a_raising_cycle(self):
        """One bad cycle used to kill the thread: the GUI then froze on 'DOWN'.

        'Connection lost' shown forever, with no error anywhere, was the only
        symptom of a dead monitor thread.
        """
        monitor = ExplodingMonitor(failures=3)
        monitor.start()
        try:
            deadline = time.time() + 6
            while time.time() < deadline:
                if monitor.explosions and monitor.consecutive_failures == 0:
                    break
                time.sleep(0.05)
            self.assertGreater(monitor.explosions, 0,
                               "the injected failure never reached the loop")
            self.assertEqual(monitor.consecutive_failures, 0,
                             "loop never got past the injected failures")
            self.assertTrue(monitor.is_alive(),
                            "monitor thread died after a failed cycle")
            self.assertTrue(monitor.get_links(), "monitor stopped publishing links")
        finally:
            monitor.stop()

    def test_packet_loss_is_a_sliding_window(self):
        """Loss must decay, or a link never gets its usability back."""
        monitor = HealthMonitor(check_interval=1.0)
        link = LinkStatus(name="L1", ip_address="10.0.0.1", state=LinkState.UP)
        monitor._links["L1"] = link
        monitor._ping_history["L1"] = deque(maxlen=30)

        # A 10-cycle outage worth of loss
        for _ in range(10):
            monitor._apply_ping_results([link], {}, {"L1": 3})
        self.assertEqual(link.state, LinkState.DOWN)
        self.assertGreater(link.packet_loss, 50)

        # Recovery: a full window of successful pings
        for _ in range(10):
            monitor._apply_ping_results([link], {"L1": [12.0, 13.0, 11.0]}, {"L1": 3})
        self.assertEqual(link.packet_loss, 0.0,
                         "packet loss kept counting an outage that ended")
        self.assertEqual(link.state, LinkState.UP)
        self.assertTrue(link.is_usable)

    def test_degraded_link_is_reported_but_not_silently_up(self):
        """Reachable yet losing half its packets is not a healthy link."""
        monitor = HealthMonitor(check_interval=1.0)
        link = LinkStatus(name="L1", ip_address="10.0.0.1", state=LinkState.UP)
        monitor._links["L1"] = link
        monitor._ping_history["L1"] = deque(maxlen=6)      # 2 cycles of 3 pings

        monitor._apply_ping_results([link], {"L1": [12.0]}, {"L1": 3})
        self.assertEqual(link.state, LinkState.DEGRADED)
        self.assertFalse(link.is_usable)

        monitor._apply_ping_results([link], {"L1": [12.0, 13.0, 11.0]}, {"L1": 3})
        monitor._apply_ping_results([link], {"L1": [12.0, 13.0, 11.0]}, {"L1": 3})
        self.assertEqual(link.state, LinkState.UP)

    def test_unsettled_cycle_does_not_mark_links_down(self):
        """Pings that ran out of budget are unknown, not failures."""
        monitor = HealthMonitor(check_interval=1.0)
        link = LinkStatus(name="L1", ip_address="10.0.0.1", state=LinkState.UP)
        monitor._links["L1"] = link
        monitor._ping_history["L1"] = deque(maxlen=30)
        monitor._apply_ping_results([link], {}, {"L1": 0})
        self.assertEqual(link.state, LinkState.UP)
        self.assertEqual(link.packet_loss, 0)

    def test_tiny_probe_sample_is_not_reported_as_throughput(self):
        """A few hundred bytes measures request overhead, not bandwidth."""

        class TinySession:
            def __init__(self, total):
                self.total = total

            def get(self, url, timeout=None, stream=None):
                total = self.total

                def body(chunk_size=65536):
                    sent = 0
                    while sent < total:
                        n = min(chunk_size, total - sent)
                        sent += n
                        yield b"\x00" * n

                return types.SimpleNamespace(
                    status_code=200,
                    raise_for_status=lambda: None,
                    iter_content=body,
                    close=lambda: None)

            def close(self):
                pass

        health_module._make_session = lambda ip: TinySession(300)
        self.assertIsNone(HealthChecker.throughput_probe("127.0.0.1"),
                          "a 300-byte fetch was reported as a throughput estimate")

        health_module._make_session = lambda ip: TinySession(300 * 1024)
        bps = HealthChecker.throughput_probe("127.0.0.1")
        self.assertIsNotNone(bps)
        self.assertGreater(bps, 0)


# --------------------------------------------------------------------------- #
# 7. Balancer / SOCKS5 proxy
# --------------------------------------------------------------------------- #

class _Origin(threading.Thread):
    """Tiny TCP echo server standing in for the internet."""

    def __init__(self):
        super().__init__(daemon=True)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(4)
        self.port = self.sock.getsockname()[1]
        self.stopped = threading.Event()

    def run(self):
        while not self.stopped.is_set():
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._echo, args=(conn,), daemon=True).start()

    def _echo(self, conn):
        try:
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                conn.sendall(data)
        except OSError:
            pass
        finally:
            conn.close()

    def stop(self):
        self.stopped.set()
        try:
            self.sock.close()
        except OSError:
            pass


class ProxyTest(unittest.TestCase):

    def setUp(self):
        self.origin = _Origin()
        self.origin.start()
        self.monitor = HealthMonitor(check_interval=3600, throughput_interval=3600)
        self.monitor._links["L1"] = LinkStatus(name="L1", ip_address="127.0.0.1",
                                               state=LinkState.UP)
        self.lb = LoadBalancer(health_monitor=self.monitor)
        self.proxy = None

    def tearDown(self):
        if self.proxy:
            self.proxy.stop()
        self.lb.stop()
        self.origin.stop()

    def _handshake(self, client, host, port):
        client.sendall(b"\x05\x01\x00")                       # no auth
        self.assertEqual(client.recv(2), b"\x05\x00")
        addr = bytes(int(p) for p in host.split("."))
        client.sendall(b"\x05\x01\x00\x01" + addr + port.to_bytes(2, "big"))
        reply = client.recv(10)
        self.assertEqual(reply[1], 0x00, f"proxy refused CONNECT: {reply!r}")

    def test_idle_tunnel_is_not_torn_down_after_the_handshake_timeout(self):
        """A quiet connection is normal; 10 seconds of silence is not an error.

        The client leg kept its handshake deadline, so any tunnel idle for
        more than 10 seconds was killed and its handler thread leaked.
        """
        self.proxy = SOCKS5Proxy(self.lb, host="127.0.0.1", port=0)
        self.assertTrue(self.proxy.start())
        port = self.proxy._server_socket.getsockname()[1]

        client = socket.create_connection(("127.0.0.1", port), timeout=10)
        client.settimeout(10)
        self._handshake(client, "127.0.0.1", self.origin.port)

        # The proxy has both legs open and idle
        deadline = time.time() + 5
        while time.time() < deadline and not self.proxy._active_clients:
            time.sleep(0.05)
        self.assertTrue(self.proxy._active_clients, "proxy tracked no connection")
        client_sock, upstream_sock = next(iter(self.proxy._active_clients))
        self.assertGreater(client_sock.gettimeout(), HANDSHAKE_TIMEOUT,
                           "client leg still carries the handshake timeout — "
                           "an idle tunnel would be killed")
        self.assertEqual(client_sock.gettimeout(), IDLE_TIMEOUT)
        self.assertEqual(upstream_sock.gettimeout(), IDLE_TIMEOUT)

        # It still works after going quiet, and it still echoes
        time.sleep(0.5)
        client.sendall(b"still here")
        self.assertEqual(client.recv(64), b"still here")

        client.close()
        # Closing one leg must release the handler: no thread, no flow rule
        deadline = time.time() + 5
        while time.time() < deadline and self.proxy._active_clients:
            time.sleep(0.05)
        self.assertFalse(self.proxy._active_clients,
                         "handler kept the connection registered after close")
        self.assertFalse(self.lb.get_active_flows(),
                         "flow rule leaked — the table grows for the life of the app")

    def test_balance_loop_stops_promptly(self):
        """stop() used to wait out the 30s sleep and then time out: every GUI
        close lost ~5 seconds with nothing happening."""
        self.lb._balance_interval = 30
        self.lb.start()
        start = time.time()
        self.lb.stop()
        elapsed = time.time() - start
        self.assertLess(elapsed, 1.0,
                        f"balancer stop took {elapsed:.1f}s — it is not interruptible")
        self.assertIsNone(self.lb._balance_thread)

    def test_flow_rule_for_a_vanished_interface_is_dropped(self):
        """A rule pointing at an interface the monitor no longer sees is dead."""
        key = "tcp:127.0.0.1:5555:127.0.0.1:80"
        self.lb._rules[key] = FlowRule(src_ip="127.0.0.1", src_port=5555,
                                       dst_ip="127.0.0.1", dst_port=80,
                                       assigned_link="L1")
        # While the link is known and usable the assignment is sticky
        self.assertEqual(
            self.lb.assign_flow("127.0.0.1", 5555, "127.0.0.1", 80), "L1")

        # The interface disappears entirely (adapter disabled, dongle pulled)
        self.lb._rules[key] = FlowRule(src_ip="127.0.0.1", src_port=5555,
                                       dst_ip="127.0.0.1", dst_port=80,
                                       assigned_link="GONE")
        self.assertEqual(
            self.lb.assign_flow("127.0.0.1", 5555, "127.0.0.1", 80), "L1",
            "a recycled source port inherited a stale assignment to a dead NIC")


if __name__ == "__main__":
    unittest.main(verbosity=2)
