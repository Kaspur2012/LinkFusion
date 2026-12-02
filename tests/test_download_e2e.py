"""
End-to-end download tests against a real HTTP server on localhost.

The other suites replace the session factory with a script, so nothing else
exercises the path a user actually runs: a real HEAD request, real Range
requests through a source-bound requests.Session, bytes landing at the right
offsets of the .part sidecar, and the rename onto the final name. It also
covers a server that hangs up mid-segment, which is what a reconnect looks
like from inside a download. The last class drives the download from the GUI's
own Add to queue / Start buttons, so the panel and the engine are checked
together rather than each against a stand-in for the other.

Run:  python tests\\test_download_e2e.py
"""

import builtins
import os
import shutil
import sys
import tempfile
import threading
import time
import types
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from PyQt6.QtWidgets import QApplication, QPushButton  # noqa: E402

import linkfusion.gui.main_window as mw  # noqa: E402
import linkfusion.downloader as dl_module  # noqa: E402
from linkfusion.downloader import PART_SUFFIX, ParallelDownloader  # noqa: E402
from linkfusion.gui.main_window import DownloadPanel, QueueItem  # noqa: E402
from linkfusion.models import LinkState, LinkStatus  # noqa: E402
from linkfusion.session import DownloadRecord, STATE_SUFFIX, Store, part_path_for  # noqa: E402

SIZE = 1024 * 1024          # 1 MiB body
SEGMENT = 128 * 1024        # -> 8 segments
BODY = (b"linkfusion-payload" * (SIZE // 17 + 1))[:SIZE]


class _Handler(BaseHTTPRequestHandler):
    """Serves BODY, honouring Range, and can misbehave on purpose."""

    protocol_version = "HTTP/1.1"

    mode = "ranges"            # ranges | no_ranges | drop_once
    delay = 0.0                # per range response, to make overlap observable
    lock = threading.Lock()
    inflight = 0
    max_inflight = 0
    range_requests = 0
    head_requests = 0
    dropped = 0
    served = []                # every range the server actually answered

    @classmethod
    def reset(cls):
        cls.mode = "ranges"
        cls.delay = 0.0
        cls.inflight = 0
        cls.max_inflight = 0
        cls.range_requests = 0
        cls.head_requests = 0
        cls.dropped = 0
        cls.served = []

    def log_message(self, fmt, *args):
        pass  # keep the test output readable

    # -- helpers

    def _parse_range(self):
        header = self.headers.get("range", "")
        if not header.startswith("bytes="):
            return None
        start, _, end = header[6:].partition("-")
        start = int(start) if start else 0
        end = int(end) if end else SIZE - 1
        return start, min(end, SIZE - 1)

    def _respond(self, want_body):
        rng = self._parse_range() if self.command == "GET" else None
        if self.command == "HEAD":
            type(self).head_requests += 1

        if rng is None or type(self).mode == "no_ranges":
            self.send_response(200)
            self.send_header("Content-Length", str(SIZE))
            if type(self).mode != "no_ranges":
                # A server that hangs up mid-segment still advertises Range
                # support: that is the case worth testing.
                self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Type", "application/octet-stream")
            self.end_headers()
            if want_body:
                self.wfile.write(BODY)
            return

        with type(self).lock:
            type(self).range_requests += 1
            type(self).inflight += 1
            type(self).max_inflight = max(type(self).max_inflight,
                                          type(self).inflight)
            # What the client asked for and the server agreed to answer: the
            # resume tests read this to prove a range was never asked twice.
            type(self).served.append((rng[0], rng[1]))
        try:
            self.send_response(206)
            self.send_header("Content-Length", str(rng[1] - rng[0] + 1))
            self.send_header("Content-Range",
                             f"bytes {rng[0]}-{rng[1]}/{SIZE}")
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()
            if not want_body:
                return
            if type(self).delay:
                # Held open on purpose: localhost would otherwise answer each
                # segment before the next request started, and 'parallel'
                # would be unfalsifiable.
                time.sleep(type(self).delay)
            payload = BODY[rng[0]:rng[1] + 1]
            if type(self).mode == "drop_once" and type(self).dropped == 0:
                # Half a segment, then the connection disappears: a peer
                # losing power mid-transfer looks exactly like this.
                type(self).dropped += 1
                self.wfile.write(payload[:len(payload) // 2])
                self.wfile.flush()
                self.close_connection = True
                return
            self.wfile.write(payload)
        finally:
            with type(self).lock:
                type(self).inflight -= 1

    def do_GET(self):
        self._respond(want_body=True)

    def do_HEAD(self):
        self._respond(want_body=False)


class _Server:
    def __init__(self):
        _Handler.reset()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}/file.bin"
        self._stopped = False

    def stop(self):
        if self._stopped:
            return
        self._stopped = True
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class _Monitor:
    """Two usable links, both on loopback: enough to drive two workers."""

    def __init__(self, links):
        self._links = {link.name: link for link in links}

    def get_links(self):
        return dict(self._links)

    def get_usable_links(self):
        return [link for link in self._links.values() if link.is_usable]


def make_monitor(count=2):
    links = [LinkStatus(name=f"Link{i}", ip_address="127.0.0.1",
                        state=LinkState.UP, est_throughput=50_000_000)
             for i in range(count)]
    return _Monitor(links)


def record_dialogs(test):
    """A modal dialog pumps a nested event loop the test never drives, so in an
    offscreen run it is indistinguishable from a hang. Record the titles
    instead of showing them."""
    shown = []

    def record(parent, title, text, *args, **kwargs):
        shown.append(title)
        return None

    patcher = mock.patch.object(mw, "QMessageBox", types.SimpleNamespace(
        information=record,
        warning=record,
        question=record,
        critical=record,
    ))
    patcher.start()
    test.addCleanup(patcher.stop)
    return shown


class DownloadEndToEndTest(unittest.TestCase):
    def setUp(self):
        self.server = _Server()
        self.dir = tempfile.mkdtemp(prefix="lf-e2e-")
        self.save_path = os.path.join(self.dir, "out.bin")
        self.done = threading.Event()
        self.outcome = []

    def tearDown(self):
        self.server.stop()
        shutil.rmtree(self.dir, ignore_errors=True)

    def _download(self, segment_size=SEGMENT, links=2, delay=0.0):
        _Handler.delay = delay
        dl = ParallelDownloader(health_monitor=make_monitor(links),
                                segment_size=segment_size,
                                idle_poll_interval=0.1,
                                stall_timeout=30.0)
        task = dl.create_task(self.server.url, self.save_path)
        dl.on_complete(lambda t: (self.outcome.append(("complete", t.status)),
                                  self.done.set()))
        dl.on_error(lambda t, e: (self.outcome.append(("error", e)),
                                  self.done.set()))
        dl.run(task)

        deadline = time.time() + 45
        while not self.done.is_set() and time.time() < deadline:
            self.done.wait(0.1)
            if task.status in ("complete", "failed", "cancelled"):
                break
        self.assertTrue(self.done.wait(0.1) or task.status in
                        ("complete", "failed", "cancelled"),
                        f"download never reached a terminal state: {task.status}")
        return dl, task

    def test_parallel_download_reassembles_the_file(self):
        dl, task = self._download(delay=0.05)

        self.assertEqual(task.status, "complete", f"outcome={self.outcome}")
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY, "reassembled file differs")
        self.assertEqual(task.total_downloaded, SIZE)

        # Proof the segments really were fetched in parallel, not in a loop.
        self.assertGreaterEqual(_Handler.max_inflight, 2,
                                "no two range requests ever overlapped")
        self.assertGreaterEqual(_Handler.range_requests, SIZE // SEGMENT)
        self.assertGreater(_Handler.head_requests, 0)

    def test_one_file_handle_for_the_whole_download(self):
        """Two links must not each open and close the sidecar per segment.

        On Windows a close() on a path another thread still has open can block
        forever; with one handle per segment a two-link download froze at its
        second pair of segments with both workers parked inside f.close() and
        no disk or network activity left. Counting opens pins the fix instead
        of the symptom, so it fails in milliseconds rather than hanging.
        """
        opens = []
        real_open = builtins.open

        def counting_open(path, mode="r", *args, **kwargs):
            opens.append((str(path), mode))
            return real_open(path, mode, *args, **kwargs)

        with mock.patch.object(dl_module, "open", counting_open, create=True):
            dl, task = self._download(delay=0.05)

        self.assertEqual(task.status, "complete", f"outcome={self.outcome}")
        sidecar = self.save_path + PART_SUFFIX
        modes = [mode for path, mode in opens if path == sidecar]
        self.assertEqual(modes.count("r+b"), 1,
                         f"expected one write handle for the whole download, "
                         f"got {len(modes)} opens: {modes}")
        self.assertEqual([m for m in modes if "w" in m],
                         [],
                         "the sidecar was re-opened for writing after the "
                         "download started, which truncates what it holds")

    def test_concurrent_writers_do_not_wedge_the_download(self):
        """The interleaving that used to freeze: two links writing segments of
        the same file with nothing delaying either of them.

        idle_poll_interval is tighter than the default because that is what
        makes the two workers land in the file region together, and
        stall_timeout is short so a regression fails here instead of hanging
        the suite the way the real deadlock did.
        """
        dl = ParallelDownloader(health_monitor=make_monitor(2),
                                segment_size=SEGMENT,
                                idle_poll_interval=0.05,
                                stall_timeout=5.0)
        task = dl.create_task(self.server.url, self.save_path)
        dl.run(task)

        deadline = time.time() + 30
        while time.time() < deadline and task.status == "downloading":
            time.sleep(0.1)

        self.assertEqual(task.status, "complete",
                         f"download wedged at {task.total_downloaded}/{SIZE} bytes")
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)

    def test_the_output_file_is_not_zero_filled_before_the_first_byte(self):
        """Extending a file to its full size is a write of that many zeros.

        A 102 GB model file used to make the engine write 102 GB of nothing
        first: three and a half minutes of the disk at full tilt while both
        links sat idle, the queue reading 'Downloading' and the per-link table
        empty because no worker existed yet. The sidecar has to start at zero
        length and grow as segments land.
        """
        path = os.path.join(self.dir, "nested", "deep", "out.bin")
        dl = ParallelDownloader(health_monitor=make_monitor(1))
        dl._create_output_file(path, 4 * 1024 ** 3)

        self.assertTrue(os.path.exists(path), "output file was not created")
        self.assertEqual(os.path.getsize(path), 0,
                         "the file was extended before a byte arrived")

    def test_a_volume_that_cannot_hold_the_file_says_so(self):
        """Better a clear refusal than a write error forty minutes in."""
        class _FullVolume:
            total = used = free = 1024

        with mock.patch.object(dl_module, "shutil",
                               types.SimpleNamespace(
                                   disk_usage=lambda p: _FullVolume())):
            dl, task = self._download()

        self.assertEqual(task.status, "failed", f"outcome={self.outcome}")
        errors = [e for kind, e in self.outcome if kind == "error"]
        self.assertTrue(errors, f"nothing was reported to the caller: {self.outcome}")
        self.assertIn("free space", errors[0].lower(), errors[0])
        self.assertFalse(os.path.exists(self.save_path + PART_SUFFIX),
                         "a download that never started left a sidecar behind")

    def test_part_sidecar_becomes_the_final_name(self):
        """The destination must not exist until the last byte is verified, and
        no sidecar may survive a successful download."""
        dl, task = self._download()

        self.assertTrue(os.path.exists(self.save_path))
        self.assertEqual(os.path.getsize(self.save_path), SIZE,
                         "a file that grew as segments landed ended the wrong length")
        leftovers = [n for n in os.listdir(self.dir) if ".linkfusion" in n]
        self.assertEqual(leftovers, [], f"sidecars left behind: {leftovers}")
        self.assertTrue(getattr(task, "_finalized", False))

    def test_server_without_range_support_falls_back(self):
        _Handler.mode = "no_ranges"
        dl, task = self._download()

        self.assertEqual(task.status, "complete", f"outcome={self.outcome}")
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)
        self.assertEqual(_Handler.range_requests, 0,
                         "a server that never advertised Range was still "
                         "split into segments")

    def test_connection_dropped_mid_segment_is_retried(self):
        """A hang-up mid-transfer is transient: the segment is fetched again
        and the file still comes out byte-identical."""
        _Handler.mode = "drop_once"
        dl, task = self._download()

        self.assertEqual(task.status, "complete", f"outcome={self.outcome}")
        self.assertGreaterEqual(_Handler.dropped, 1)
        self.assertGreater(_Handler.range_requests, SIZE // SEGMENT,
                           "the truncated segment was never asked for again")
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)

    def test_unreachable_server_reports_and_exits(self):
        """The engine must fail, not hang, when the port is dead."""
        self.server.stop()                    # nothing is listening any more
        port = self.server.port

        dl = ParallelDownloader(health_monitor=make_monitor(1),
                                segment_size=SEGMENT, idle_poll_interval=0.1,
                                max_retries=1)
        errors = []
        task = dl.create_task(f"http://127.0.0.1:{port}/file.bin", self.save_path)
        dl.on_error(lambda t, e: errors.append(e))
        dl.run(task)

        deadline = time.time() + 45
        while task.status == "downloading" and time.time() < deadline:
            time.sleep(0.1)
        self.assertEqual(task.status, "failed", "connection refused should end the task")
        self.assertTrue(errors, "no reason was reported for the failure")
        self.assertFalse(os.path.exists(self.save_path))


class ResumeEndToEndTest(unittest.TestCase):
    """Stop a download, throw away the process, start it again.

    Two things have to be true and both are easy to get half right: the bytes
    already on disk must not be asked for a second time, and everything else
    must be. The first alone is not enough — a record that skips a range the
    file does not really hold produces a finished file that is quietly wrong,
    and nobody is going to read 96 GB end to end to find out. So each test here
    checks the ranges the server was asked for *and* compares the reassembled
    file with the original.
    """

    def setUp(self):
        self.server = _Server()
        self.dir = tempfile.mkdtemp(prefix="lf-resume-")
        self.save_path = os.path.join(self.dir, "out.bin")

    def tearDown(self):
        self.server.stop()
        shutil.rmtree(self.dir, ignore_errors=True)

    def _downloader(self):
        # A fresh object per run: the only thing a restarted program has in
        # common with the one that stopped is the two files on disk.
        return ParallelDownloader(health_monitor=make_monitor(2),
                                  segment_size=SEGMENT,
                                  idle_poll_interval=0.05,
                                  stall_timeout=30.0)

    def _stop_after_first_segments(self, finished=2):
        """Download a little, then stop the way closing the program stops it."""
        _Handler.delay = 0.35          # a segment is slow enough to interrupt
        dl = self._downloader()
        task = dl.create_task(self.server.url, self.save_path)
        dl.run(task)

        deadline = time.time() + 30
        while time.time() < deadline:
            if sum(1 for c in task.chunks if c.is_complete) >= finished:
                break
            time.sleep(0.02)
        else:
            self.fail("no segment ever completed")

        dl.pause(task)
        dl.cancel(task, delete_file=False)
        self.assertEqual(task.status, "cancelled")

        record = DownloadRecord.load_for(self.save_path)
        self.assertIsNotNone(record, "stopping left no progress record")
        self.assertTrue(record.ranges, "the record holds no finished ranges")
        return task, record

    def _run_to_end(self, dl, task):
        """Start a download the way a restarted program does, and wait."""
        dl.run(task)                     # non-blocking: starts the threads
        deadline = time.time() + 90
        while time.time() < deadline and task.status not in (
                "complete", "failed", "cancelled"):
            time.sleep(0.05)
        self.assertEqual(task.status, "complete",
                         f"resume ended as {task.status} at "
                         f"{task.total_downloaded}/{SIZE}: "
                         f"{getattr(task, '_fatal_error', None)}")
        return task

    def test_the_restarted_download_skips_what_is_on_disk(self):
        _, record = self._stop_after_first_segments()
        already = list(record.ranges)
        asked_before = len(_Handler.served)
        resumed_from = record.completed_bytes

        dl = self._downloader()
        task = dl.create_task(self.server.url, self.save_path)
        self._run_to_end(dl, task)

        asked_after = _Handler.served[asked_before:]
        for start, end in asked_after:
            for held_from, held_to in already:
                self.assertFalse(
                    start <= held_to and held_from <= end,
                    f"bytes {start}-{end} were fetched again although "
                    f"{held_from}-{held_to} were already on disk")
        fetched = sum(end - start + 1 for start, end in asked_after)
        self.assertGreater(fetched, 0, "nothing was fetched, so nothing resumed")
        self.assertLess(fetched, SIZE, "the whole file was fetched again")
        self.assertEqual(task._resumed_bytes, resumed_from,
                         "the download did not credit what the record held")

        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY, "the resumed file differs")
        self.assertEqual(os.path.getsize(self.save_path), SIZE)
        self.assertIsNone(DownloadRecord.load_for(self.save_path),
                          "a finished download still claims to be in progress")
        self.assertEqual([n for n in os.listdir(self.dir) if ".linkfusion" in n],
                         [], "leftovers survived the finish")

    def test_progress_is_refused_when_the_server_file_changed(self):
        """Same name, different bytes: what a repo does when it republishes."""
        _, record = self._stop_after_first_segments()
        asked_before = len(_Handler.served)
        record.total_size = SIZE + SEGMENT      # the file grew since we looked
        record.write()

        dl = self._downloader()
        task = dl.create_task(self.server.url, self.save_path)
        self._run_to_end(dl, task)

        asked_after = _Handler.served[asked_before:]
        self.assertEqual(sum(end - start + 1 for start, end in asked_after),
                         SIZE, "bytes of a file that is no longer there were kept")
        self.assertEqual(task._resumed_bytes, 0)
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)

    def test_progress_is_refused_when_the_partial_was_cut_down(self):
        """The .part is the user's file: it may be edited, moved, truncated."""
        _, record = self._stop_after_first_segments()
        asked_before = len(_Handler.served)
        with open(self.save_path + PART_SUFFIX, "r+b") as fh:
            fh.truncate(1024)

        dl = self._downloader()
        task = dl.create_task(self.server.url, self.save_path)
        self._run_to_end(dl, task)

        asked_after = _Handler.served[asked_before:]
        self.assertEqual(sum(end - start + 1 for start, end in asked_after),
                         SIZE, "a record was honoured for bytes no longer there")
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)

    def test_a_sidecar_without_a_record_starts_from_zero(self):
        """A partial left by an older build has nothing to vouch for it.

        Trusting a file merely because it is there would let any .part of the
        right name stand in for progress on a different URL or a different
        version of the same file.
        """
        part = self.save_path + PART_SUFFIX
        with open(part, "wb") as fh:
            fh.write(b"x" * (SIZE // 2))
        self.assertFalse(os.path.exists(self.save_path + STATE_SUFFIX))

        dl = self._downloader()
        task = dl.create_task(self.server.url, self.save_path)
        self._run_to_end(dl, task)

        self.assertEqual(task._resumed_bytes, 0)
        self.assertEqual(sum(end - start + 1 for start, end in _Handler.served),
                         SIZE)
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)


class GuiQueueTest(unittest.TestCase):
    """Add to queue and Start, driven through their real signals, against the
    real engine and a real server.

    A button that reaches a handler but hands it the wrong object is invisible
    to a test that calls the handler with a hand-made task, and invisible to a
    test that hands the engine a fake task too. This is the seam between them.
    """

    @classmethod
    def setUpClass(cls):
        cls.app = QApplication.instance() or QApplication([])

    def setUp(self):
        self.server = _Server()
        self.dir = tempfile.mkdtemp(prefix="lf-gui-")
        self.save_path = os.path.join(self.dir, "out.bin")
        self.downloader = ParallelDownloader(health_monitor=make_monitor(2),
                                             segment_size=SEGMENT,
                                             idle_poll_interval=0.05,
                                             stall_timeout=30.0)
        # The panel remembers its list between runs now: that file belongs in a
        # folder of its own, not in the user's queue and not beside the bytes.
        self.store_dir = tempfile.mkdtemp(prefix="lf-gui-queue-")
        self.panel = DownloadPanel(self.downloader,
                                   store=Store(folder=self.store_dir))

    def tearDown(self):
        _Handler.delay = 0.0
        self.panel._stop_event.set()
        self.panel._generation += 1
        self.server.stop()
        shutil.rmtree(self.store_dir, ignore_errors=True)
        for name in os.listdir(self.dir):
            try:
                os.remove(os.path.join(self.dir, name))
            except OSError:
                pass
        os.rmdir(self.dir)

    def _click(self, label):
        for b in self.panel.findChildren(QPushButton):
            if b.text() == label:
                b.click()
                self.app.processEvents()
                return
        self.fail(f"no button labelled {label!r}")

    def _wait(self, predicate, what, timeout=60.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.app.processEvents()
            if predicate():
                return
            time.sleep(0.05)
        self.fail(f"timed out waiting for {what}")

    def _stub_dialogs(self):
        """Modals block the test; answer them instead."""
        return record_dialogs(self)

    def test_add_and_start_write_the_file(self):
        shown = self._stub_dialogs()
        self.panel.url_input.setText(self.server.url)
        self.panel.output_path.setText(self.save_path)

        self._click("Add to queue")
        self.assertEqual(len(self.panel._queue_items), 1)
        self._click("Start")

        self._wait(lambda: not self.panel._queue_running, "the queue to finish")
        item = self.panel._queue_items[0]
        self.assertEqual(item.status, QueueItem.FINISHED,
                         f"{item.status}: {item.error}")
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)
        self.assertEqual([n for n in os.listdir(self.dir) if ".part" in n], [])
        self.assertEqual(self.panel.progress_bar.value(), 100)
        # A single-item queue still reports through the completion dialog.
        self.assertIn("Download Complete", shown)

    def test_a_finished_queue_asks_windows_to_shut_down(self):
        """The real worker's natural end must reach the shut-down box.

        A tick that only fires on a hand-made call to the finished handler
        would leave an overnight run with the PC still on in the morning. The
        command is recorded here, never run.
        """
        self._stub_dialogs()
        commands = []
        real = mw.run_shutdown
        mw.run_shutdown = lambda *args: commands.append(args)
        self.addCleanup(setattr, mw, "run_shutdown", real)
        self.panel.shutdown_check.setChecked(True)
        self.panel.url_input.setText(self.server.url)
        self.panel.output_path.setText(self.save_path)

        self._click("Add to queue")
        self._click("Start")

        self._wait(lambda: not self.panel._queue_running, "the queue to finish")
        self.assertEqual(self.panel._queue_items[0].status, QueueItem.FINISHED)
        self.assertEqual([("/s", "/t", str(mw.SHUTDOWN_GRACE_SECONDS))], commands)
        self.assertTrue(self.panel._shutdown_pending)
        self.assertTrue(self.panel.shutdown_check.isChecked())

    def _row_status(self, name):
        """Status cell of one connection's row; the name sits behind its box."""
        table = self.panel.chunk_table
        for i in range(table.rowCount()):
            item = table.item(i, 1)
            if item and item.text() == name:
                return table.item(i, 6).text()
        return None

    def test_a_link_that_drops_mid_download_stops_reading_active(self):
        """Two connections, one unplugged: the panel said both were working.

        The status column used to answer 'has this link finished a segment
        ever', which stays true long after the adapter is gone. This drives
        the real engine, the real server and the real table, and pulls a link
        out from under a download in progress.
        """
        self._stub_dialogs()
        _Handler.delay = 0.5            # a segment takes about half a second
        monitor = self.downloader.health_monitor
        self.panel.url_input.setText(self.server.url)
        self.panel.output_path.setText(self.save_path)

        self._click("Add to queue")
        self._click("Start")

        self._wait(lambda: (self._row_status("Link0") == "active"
                            and self._row_status("Link1") == "active"),
                   "both links to be listed as active", timeout=20)

        monitor._links["Link1"].state = LinkState.DOWN
        self._wait(lambda: self._row_status("Link1") == "down",
                   "the dropped link to stop reading active", timeout=15)

        # The surviving link carries the download, and the file is intact
        self._wait(lambda: not self.panel._queue_running, "the queue to finish")
        item = self.panel._queue_items[0]
        self.assertEqual(item.status, QueueItem.FINISHED, item.error)
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY)


class CloseAndReopenTest(unittest.TestCase):
    """Pause a download, close the program, open it again, press Start.

    The report this was written against: "if I started a download, pause it,
    exit, open it back up, all download would be gone", with the partial file
    still sitting in the destination folder and nothing in the window referring
    to it. The engine half of that works on records and the GUI half works on
    rows, and the download was going missing in the space between them, so this
    drives both through their real objects — real panel, real queue worker, real
    engine, real server — and a second panel built out of nothing but the files
    the first one left on disk.
    """

    @classmethod
    def setUpClass(cls):
        cls.app = QApplication.instance() or QApplication([])

    def setUp(self):
        self.server = _Server()
        self.dir = tempfile.mkdtemp(prefix="lf-reopen-")
        self.store_dir = tempfile.mkdtemp(prefix="lf-reopen-queue-")
        self.save_path = os.path.join(self.dir, "out.bin")

    def tearDown(self):
        _Handler.delay = 0.0
        self.server.stop()
        shutil.rmtree(self.dir, ignore_errors=True)
        shutil.rmtree(self.store_dir, ignore_errors=True)

    def _panel(self):
        """A session of the program. The second call shares nothing with the
        first but the two folders on disk, which is the point."""
        downloader = ParallelDownloader(health_monitor=make_monitor(2),
                                        segment_size=SEGMENT,
                                        idle_poll_interval=0.05,
                                        stall_timeout=30.0)
        return DownloadPanel(downloader, store=Store(folder=self.store_dir))

    def _pump(self, predicate, what, timeout=90.0):
        """Wait with the event loop running: the queue worker reports through
        signals, and nothing it says is delivered while the GUI is not pumping."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.app.processEvents()
            if predicate():
                self.app.processEvents()
                return
            time.sleep(0.02)
        self.fail(f"timed out waiting for {what}")

    def test_a_paused_download_waits_there_when_the_program_reopens(self):
        # A single-item queue reports its result in a dialog, and a dialog an
        # offscreen run cannot see is a run that never ends.
        record_dialogs(self)
        _Handler.delay = 0.2          # a segment is slow enough to interrupt
        panel = self._panel()
        panel.url_input.setText(self.server.url)
        panel.output_path.setText(self.save_path)
        panel._add_to_queue()
        panel._start_queue()

        self._pump(lambda: panel.current_task is not None and
                   sum(1 for c in panel.current_task.chunks if c.is_complete) >= 2,
                   "two segments to land on disk", timeout=30)
        panel._toggle_pause()         # the Pause button
        self.assertEqual(panel._queue_items[0].status, QueueItem.PAUSED)

        panel._shutdown()             # exactly what closing the window does

        record = DownloadRecord.load_for(self.save_path)
        self.assertIsNotNone(record, "closing the program left no progress record")
        self.assertTrue(record.ranges, "the record holds no finished ranges")
        already = list(record.ranges)
        resumed_from = record.completed_bytes
        asked_before = len(_Handler.served)
        self.assertTrue(os.path.exists(part_path_for(self.save_path)),
                        "the partial file was deleted on close")
        self.assertFalse(os.path.exists(self.save_path),
                         "a part-finished download was renamed to the final name")

        again = self._panel()
        self.assertEqual(len(again._queue_items), 1,
                         "the reopened program lists no downloads at all")
        item = again._queue_items[0]
        self.assertEqual(item.status, QueueItem.PAUSED,
                         f"a part-finished download came back as {item.status}")
        self.assertEqual(item.downloaded, resumed_from,
                         "the row does not show what is already on disk")

        again._start_queue()
        self._pump(lambda: not again._queue_running, "the reopened queue to finish")
        self._pump(lambda: item.status in (QueueItem.FINISHED, QueueItem.FAILED),
                   "the row to report an end", timeout=10)

        self.assertEqual(item.status, QueueItem.FINISHED, item.error)
        with open(self.save_path, "rb") as fh:
            self.assertEqual(fh.read(), BODY,
                             "the continued file is not the file that was served")
        for start, end in _Handler.served[asked_before:]:
            for held_from, held_to in already:
                self.assertFalse(
                    start <= held_to and held_from <= end,
                    f"bytes {start}-{end} were fetched again after the restart "
                    f"although {held_from}-{held_to} were already on disk")
        self.assertEqual([n for n in os.listdir(self.dir) if ".linkfusion" in n],
                         [], "a sidecar outlived the finished download")


class ReleasedLinkTest(unittest.TestCase):
    """A connection the user takes back while a download is running.

    The feature exists because a film is buffering on that connection. The
    engine's side of the promise is narrow and worth pinning down: no new work
    goes to a released link, the download finishes on what is left, and ticking
    it again puts it back in without disturbing the running task.
    """

    def setUp(self):
        self.server = _Server()
        self.dir = tempfile.mkdtemp(prefix="lf-e2e-release-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.save_path = os.path.join(self.dir, "out.bin")
        # Small segments, slowly served: the download has to last long enough
        # for a connection to leave it and come back.
        _Handler.delay = 0.08

    def tearDown(self):
        _Handler.delay = 0.0
        self.server.stop()

    def _start(self, monitor):
        dl = ParallelDownloader(health_monitor=monitor,
                                segment_size=SEGMENT // 8,
                                idle_poll_interval=0.05,
                                stall_timeout=30.0)
        task = dl.create_task(self.server.url, self.save_path)
        self.claims = []
        original = dl._download_segment

        def spy(task_, segment, nic_ip, link):
            # Which connection each segment was actually worked on: the links
            # are all loopback, so the requests themselves cannot tell them apart.
            self.claims.append((link.name, segment.start_byte))
            return original(task_, segment, nic_ip, link)

        dl._download_segment = spy
        dl.run(task)                     # non-blocking: starts the threads
        return dl, task

    def _wait(self, predicate, what, timeout=60.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        self.fail(f"timed out waiting for {what}")

    def _wait_for_the_end(self, task):
        self._wait(lambda: task.status in ("complete", "failed", "cancelled"),
                   "the download to end")
        self.assertEqual("complete", task.status,
                         f"ended as {task.status}: "
                         f"{getattr(task, '_fatal_error', None)}")

    def _released_worker_is_gone(self, task):
        worker = getattr(task, "_workers", {}).get("Link1")
        return worker is None or not worker.is_alive()

    def test_a_released_connection_does_no_more_work(self):
        monitor = make_monitor(2)
        dl, task = self._start(monitor)
        self._wait(lambda: len(self.claims) >= 2, "two segments to be claimed")
        self.assertTrue(any(name == "Link1" for name, _ in self.claims),
                        "Link1 never took a segment: this would prove nothing")

        after = len(self.claims)
        monitor._links["Link1"].user_disabled = True

        self._wait_for_the_end(task)
        late = [claim for claim in self.claims[after:] if claim[0] == "Link1"]
        self.assertEqual([], late, "Link1 kept downloading after being released")
        with open(self.save_path, "rb") as fh:
            self.assertEqual(BODY, fh.read(),
                             "the file left by the remaining connection is not "
                             "the file that was served")

    def test_taking_it_back_puts_it_to_work_again(self):
        monitor = make_monitor(2)
        dl, task = self._start(monitor)
        self._wait(lambda: len(self.claims) >= 2, "two segments to be claimed")

        monitor._links["Link1"].user_disabled = True
        self._wait(lambda: self._released_worker_is_gone(task),
                   "the released connection to stop working")

        after = len(self.claims)
        monitor._links["Link1"].user_disabled = False
        self._wait(
            lambda: any(name == "Link1" for name, _ in self.claims[after:]),
            "the ticked connection to be put back to work")

        self._wait_for_the_end(task)
        with open(self.save_path, "rb") as fh:
            self.assertEqual(BODY, fh.read())


if __name__ == "__main__":
    unittest.main(verbosity=2)
