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

    @classmethod
    def reset(cls):
        cls.mode = "ranges"
        cls.delay = 0.0
        cls.inflight = 0
        cls.max_inflight = 0
        cls.range_requests = 0
        cls.head_requests = 0
        cls.dropped = 0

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
        leftovers = [n for n in os.listdir(self.dir) if ".linkfusion.part" in n]
        self.assertEqual(leftovers, [], f"sidecar left behind: {leftovers}")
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
        self.panel = DownloadPanel(self.downloader)

    def tearDown(self):
        _Handler.delay = 0.0
        self.panel._stop_event.set()
        self.panel._generation += 1
        self.server.stop()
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
        """A modal dialog pumps a nested event loop the test never drives, so
        in an offscreen run it is indistinguishable from a hang. Record the
        titles instead of showing them."""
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
        self.addCleanup(patcher.stop)
        return shown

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

    def _row_status(self, name):
        table = self.panel.chunk_table
        for i in range(table.rowCount()):
            item = table.item(i, 0)
            if item and item.text() == name:
                return table.item(i, 5).text()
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
