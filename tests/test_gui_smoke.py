"""
GUI tests for LinkFusion, run offscreen (no display, no bound ports).

Covers the things that used to break the window rather than the download:
an exception in a slot taking the whole process with it, interface rows that
outlive their adapter (and hand a click to the wrong interface), the proxy
port being bound before anyone asked for it, and shutdown that skipped a
component after the first one raised.

Run:  python tests\\test_gui_smoke.py
Needs PyQt6; the offscreen platform plugin is selected automatically.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import types
import unittest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from unittest import mock

from PyQt6.QtWidgets import QApplication, QPushButton  # noqa: E402

import linkfusion.gui.main_window as mw  # noqa: E402
from linkfusion import session  # noqa: E402
from linkfusion.gui.main_window import (  # noqa: E402
    DownloadPanel, InterfaceMonitorWidget, QueueItem, ThroughputGraph,
)
from linkfusion.models import DownloadTask, LinkStatus, LinkState  # noqa: E402

APP = None


def setUpModule():
    global APP
    APP = QApplication.instance() or QApplication([])


def scratch_store(test):
    """A download list of the test's own, in a folder that goes away.

    The panel now reads and writes the queue it shows between runs, so a test
    built without this would both edit the downloads the user really has queued
    and start from whatever they happened to leave there.
    """
    folder = tempfile.mkdtemp(prefix="lf-queue-test-")
    test.addCleanup(shutil.rmtree, folder, True)
    return session.Store(folder=folder)


def stub_dialogs(test, answer=None):
    """Answer a modal instead of showing one.

    A modal pumps a nested event loop that an offscreen test never drives, so
    showing one is indistinguishable from hanging the run. `answer` is either a
    QMessageBox.StandardButton for the static helpers, or the text of the
    button to press on a box the code assembles itself — "Keep for later",
    "Delete now". Returns the titles of the dialogs that were asked.
    """
    from PyQt6.QtWidgets import QMessageBox as Real
    wanted = Real.StandardButton.No if answer is None else answer
    asked = []

    class FakeBox:
        StandardButton = Real.StandardButton
        ButtonRole = Real.ButtonRole

        def __init__(self, parent=None):
            self._buttons = {}
            self._clicked = None

        def setWindowTitle(self, text):
            asked.append(text)

        def setText(self, text):
            pass

        def setInformativeText(self, text):
            pass

        def setDefaultButton(self, button):
            pass

        def addButton(self, button, role=None):
            key = button if isinstance(button, str) else str(button)
            self._buttons[key] = button
            return button

        def exec(self):
            key = wanted if isinstance(wanted, str) else str(wanted)
            self._clicked = self._buttons.get(key)
            return 0

        def clickedButton(self):
            return self._clicked

        @classmethod
        def question(cls, *args, **kwargs):
            asked.append(args[1] if len(args) > 1 else "question")
            if isinstance(wanted, str):
                return cls.StandardButton.No
            return wanted

        @classmethod
        def warning(cls, *args, **kwargs):
            asked.append(args[1] if len(args) > 1 else "warning")

        @classmethod
        def information(cls, *args, **kwargs):
            asked.append(args[1] if len(args) > 1 else "information")

        @classmethod
        def critical(cls, *args, **kwargs):
            asked.append(args[1] if len(args) > 1 else "critical")

    patcher = mock.patch.object(mw, "QMessageBox", FakeBox)
    patcher.start()
    test.addCleanup(patcher.stop)
    return asked


# --------------------------------------------------------------------- fakes

class FakeMonitor:
    """Stands in for HealthMonitor: no threads, no ICMP."""

    def __init__(self, links=None):
        self.check_interval = 5
        self.throughput_interval = 30
        self.disabled_calls = []
        self._callback = None
        self.callbacks = []
        self.links = dict(links or {})
        self.started = False
        self.stopped = False

    def start(self):
        self.started = True

    def stop(self):
        self.stopped = True

    def on_update(self, callback):
        self._callback = callback
        self.callbacks.append(callback)

    def tick(self):
        """One monitoring cycle, delivered the way the real loop delivers it."""
        snapshot = self.get_links()
        for callback in list(self.callbacks):
            callback(snapshot)

    def get_links(self):
        return dict(self.links)

    def discover_and_init(self):
        pass

    def set_link_disabled(self, name, disabled):
        self.disabled_calls.append((name, disabled))
        link = self.links.get(name)
        if link is not None:
            link.user_disabled = disabled


class FakeDownloader:
    """Stands in for ParallelDownloader: records calls, does no I/O."""

    def __init__(self):
        self.max_retries = 3
        self.segment_size = 16 * 1024 * 1024
        self.cancelled = []
        self.started = []
        self.paused = []
        self.resumed = []
        self.callbacks = {}
        self.block_run = False
        self.run_entered = threading.Event()
        self.release = threading.Event()

    # Callback registration, mirroring ParallelDownloader.
    def on_progress(self, cb):
        self.callbacks["progress"] = cb

    def on_complete(self, cb):
        self.callbacks["complete"] = cb

    def on_error(self, cb):
        self.callbacks["error"] = cb

    def on_chunk_complete(self, cb):
        self.callbacks["chunk"] = cb

    def on_cancelled(self, cb):
        self.callbacks["cancelled"] = cb

    def create_task(self, url, save_path):
        # A real DownloadTask: the queue worker reads total_size, progress and
        # friends off it, and a thinner stand-in drifts.
        task = DownloadTask(url=url, save_path=save_path)
        task.status = "downloading"
        return task

    def run(self, task):
        self.started.append(task)
        if self.block_run:
            # Hold the queue worker inside a download so the GUI can be driven
            # against a task that is genuinely in progress.
            self.run_entered.set()
            self.release.wait(10)
            if task.status == "cancelled":
                return task
        task.status = "complete"
        return task

    def cancel(self, task, delete_file=True):
        self.cancelled.append((task, delete_file))
        task.status = "cancelled"

    def pause(self, task):
        self.paused.append(task)
        task.status = "paused"
        return True

    def resume(self, task):
        self.resumed.append(task)
        task.status = "downloading"
        return True


class FakeProxy:
    """Stands in for SOCKS5Proxy: never touches a socket."""

    def __init__(self, *args, **kwargs):
        self.port = kwargs.get("port", 1080)
        self.is_running = False
        self.starts = 0
        self.stops = 0
        self.bind_fails = False

    def start(self):
        self.starts += 1
        if self.bind_fails:
            return False
        self.is_running = True
        return True

    def stop(self):
        self.stops += 1
        self.is_running = False


def make_link(name, ip="10.0.0.1", state=LinkState.UP):
    return LinkStatus(name=name, ip_address=ip, state=state)


def chunk_row(table, name):
    """One connection's row in the Download Chunks table.

    Column 0 is the include box, so the cells start at the name: [0] the
    connection, [4] its speed, [5] its status.
    """
    for i in range(table.rowCount()):
        item = table.item(i, 1)
        if item is not None and item.text() == name:
            return [table.item(i, col).text() for col in range(1, 7)]
    raise AssertionError(f"no row for {name}")


# --------------------------------------------------------------------- tests

class SafeSlotTest(unittest.TestCase):
    """The guard that keeps a widget bug from killing a running download."""

    def test_swallows_the_error_and_keeps_the_name(self):
        @mw.safe_slot
        def boom(value):
            raise ValueError("boom")

        self.assertIsNone(boom(1))
        self.assertEqual(boom.__name__, "boom")

    def test_does_not_swallow_a_real_exit(self):
        @mw.safe_slot
        def bye():
            raise SystemExit(3)

        with self.assertRaises(SystemExit):
            bye()

    def test_forwards_only_the_arguments_the_slot_declares(self):
        """The guard must stay invisible to PyQt's argument matching.

        safe_slot replaces the method with a (*args, **kwargs) wrapper, so
        PyQt cannot see how many arguments the real slot accepts and hands it
        all of them. 'clicked' carries a checked flag: a handler written as
        def f(self) is called as f(self, False), and TypeError is exactly what
        used to make every button in the window do nothing.
        """
        seen = []

        class Widget:
            @mw.safe_slot
            def on_click(self):
                seen.append("click")

            @mw.safe_slot
            def on_row(self, row, value):
                seen.append(("row", row, value))

        w = Widget()
        w.on_click(False)                      # as clicked.emit(checked) does
        w.on_row(2, 50)                        # a signal that really has args
        self.assertEqual(seen, ["click", ("row", 2, 50)])

    def test_a_real_type_error_is_still_reported(self):
        """Trimming arguments must not hide errors raised inside the slot."""
        @mw.safe_slot
        def slot(value):
            raise TypeError("from inside the body")

        import importlib
        safe_slot_mod = importlib.import_module("linkfusion.gui.safe_slot")
        with mock.patch.object(safe_slot_mod, "report_internal_error") as reported:
            self.assertIsNone(slot(1))
        reported.assert_called_once()

    def test_pyqt_really_does_abort_an_unguarded_slot(self):
        """Why safe_slot exists, rather than a notify() override or excepthook.

        Run in a child process because the point is that the child dies.
        """
        child = textwrap.dedent("""
            import os, sys
            os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
            sys.argv = [sys.argv[0]]
            from PyQt6.QtWidgets import QApplication, QPushButton
            app = QApplication([])
            btn = QPushButton("x")
            btn.clicked.connect(lambda: (_ for _ in ()).throw(ValueError("slot exploded")))
            btn.click()
            print("SURVIVED", flush=True)
        """)
        proc = subprocess.run(
            [sys.executable, "-c", child],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180)
        self.assertNotEqual(proc.returncode, 0,
                            "PyQt survived an unguarded slot: safe_slot's "
                            "premise (and this test) should be revisited")


class ThroughputGraphTest(unittest.TestCase):
    def test_scales_to_the_visible_window(self):
        graph = ThroughputGraph()
        for _ in range(100):
            graph.add_point(5.0)
        self.assertAlmostEqual(graph.max_value, 6.0)

        # The spike must leave the window, or everything after it is drawn
        # flat on the baseline.
        for _ in range(100):
            graph.add_point(0.1)
        self.assertLess(graph.max_value, 1.5)

    def test_paints(self):
        graph = ThroughputGraph()
        graph.resize(300, 120)
        graph.add_point(1.0)
        graph.add_point(2.0)
        self.assertIsNotNone(graph.grab())


class InterfaceTableTest(unittest.TestCase):
    def setUp(self):
        self.monitor = FakeMonitor()
        self.widget = InterfaceMonitorWidget(self.monitor)

    def test_rows_for_vanished_interfaces_are_removed(self):
        self.widget._update_table({"L1": make_link("L1"), "L2": make_link("L2")})
        self.assertEqual(self.widget.table.rowCount(), 2)

        self.widget._update_table({"L2": make_link("L2")})
        self.assertEqual(self.widget.table.rowCount(), 1)
        self.assertEqual(self.widget.table.item(0, 0).text(), "L2")

    def test_a_shifted_row_does_not_inherit_another_link_checkbox(self):
        """Row 0 used to keep L1's checkbox after L1's row was removed, so
        ticking 'Include' disabled the wrong interface."""
        self.widget._update_table({"L1": make_link("L1"), "L2": make_link("L2")})
        self.widget._update_table({"L2": make_link("L2")})

        box = self.widget.table.cellWidget(0, 7)
        self.assertEqual(box.property("link_name"), "L2")
        box.setChecked(False)
        self.assertEqual(self.monitor.disabled_calls, [("L2", True)])

    def test_refresh_does_not_echo_the_checkbox_back_to_the_monitor(self):
        self.widget._update_table({"L1": make_link("L1")})
        self.widget._update_table({"L1": make_link("L1")})
        self.assertEqual(self.monitor.disabled_calls, [])

    def test_state_is_displayed_for_a_degraded_link(self):
        self.widget._update_table({"L1": make_link("L1", state=LinkState.DEGRADED)})
        self.assertEqual(self.widget.table.item(0, 2).text(), "DEGRADED")


class DownloadPanelTest(unittest.TestCase):
    def setUp(self):
        self.downloader = FakeDownloader()
        self.panel = DownloadPanel(self.downloader, store=scratch_store(self))

    def test_add_and_rebuild_the_queue(self):
        self.panel.url_input.setText("http://example.invalid/a.bin")
        self.panel.output_path.setText(os.path.join("a", "a.bin"))
        self.panel._add_to_queue()
        self.assertEqual(len(self.panel._queue_items), 1)
        self.assertEqual(self.panel.queue_table.rowCount(), 1)
        self.assertEqual(self.panel.queue_count_label.text(), "1 items (1 queued)")

    def test_reorder_only_swaps_queued_items(self):
        items = [QueueItem(f"http://e/{i}", f"/tmp/{i}") for i in range(3)]
        items[1].status = QueueItem.DOWNLOADING
        first, second = items[0], items[1]
        self.panel._queue_items = list(items)     # a copy: the panel mutates it
        self.panel._rebuild_queue_table()

        self.panel._on_move_item(first, +1)
        self.assertIs(self.panel._queue_items[0], first)

        second.status = QueueItem.QUEUED
        self.panel._on_move_item(first, +1)
        self.assertIs(self.panel._queue_items[1], first)
        self.assertIs(self.panel._queue_items[0], second)

    def test_deleting_the_active_item_cancels_it(self):
        stub_dialogs(self, "Delete now")
        items = [QueueItem("http://e/0", "0.bin"), QueueItem("http://e/1", "1.bin")]
        keep = items[1]
        self.panel._queue_items = list(items)
        self.panel._current_item = items[0]
        task = self.panel.current_task = self.downloader.create_task("u", "0.bin")

        self.panel._on_delete_item(items[0])

        self.assertEqual(self.panel._queue_items, [keep])
        self.assertEqual(self.downloader.cancelled, [(task, True)])
        self.assertIsNone(self.panel._current_item)

    def test_removing_the_active_item_can_keep_the_partial_file(self):
        """Answering "Keep for later" costs nothing that can be got back: the
        row goes, the bytes stay, and the progress record says which of them
        are intact, so adding the URL again continues instead of restarting."""
        stub_dialogs(self, "Keep for later")
        items = [QueueItem("http://e/0", "0.bin")]
        self.panel._queue_items = list(items)
        self.panel._current_item = items[0]
        task = self.panel.current_task = self.downloader.create_task("u", "0.bin")

        self.panel._on_delete_item(items[0])

        self.assertEqual(self.panel._queue_items, [])
        self.assertEqual(self.downloader.cancelled, [(task, False)])

    def test_saying_no_to_a_delete_changes_nothing(self):
        """The ✕ is one click and no confirmation of its own; the question is
        the only thing standing between it and a cancelled download."""
        stub_dialogs(self, "No")
        items = [QueueItem("http://e/0", "0.bin")]
        self.panel._queue_items = list(items)
        self.panel._current_item = items[0]
        task = self.panel.current_task = self.downloader.create_task("u", "0.bin")

        self.panel._on_delete_item(items[0])

        self.assertEqual(self.panel._queue_items, items)
        self.assertEqual(self.downloader.cancelled, [])
        self.assertIs(self.panel._current_item, items[0])
        self.assertEqual(task.status, "downloading")

    def test_clear_queue_empties_and_stops(self):
        items = [QueueItem("http://e/0", "0.bin")]
        self.panel._queue_items = list(items)
        task = self.panel.current_task = self.downloader.create_task("u", "0.bin")

        self.panel._clear_queue()

        self.assertEqual(self.panel._queue_items, [])
        self.assertEqual(self.panel.queue_table.rowCount(), 0)
        self.assertEqual(self.downloader.cancelled, [(task, True)])
        self.assertTrue(self.panel._stop_event.is_set())
        self.assertFalse(self.panel.start_btn.isEnabled() is False)

    def test_queue_finished_reports_what_it_did(self):
        self.panel._queue_running = True
        self.panel._on_queue_finished("Queue finished: 1/2 completed")
        self.assertFalse(self.panel._queue_running)
        self.assertEqual(self.panel.pause_btn.text(), "Pause")

    def test_cancelled_download_does_not_show_a_full_bar(self):
        task = types.SimpleNamespace(progress=0.25, status="cancelled",
                                     total_size=100, total_downloaded=25)
        self.panel._on_complete(task)
        self.assertEqual(self.panel.progress_bar.value(), 25)

    def test_item_started_clears_the_previous_file_stats(self):
        self.panel.speed_label.setText("Speed: 9.9 MB/s")
        self.panel.size_label.setText("Size: 9.9 / 9.9 MB")
        self.panel._on_item_started()
        self.assertEqual(self.panel.speed_label.text(), "Speed: --")
        self.assertEqual(self.panel.size_label.text(), "Size: --")
        self.assertEqual(self.panel.progress_bar.value(), 0)

    def test_progress_from_a_finished_download_is_ignored(self):
        stale = types.SimpleNamespace(progress=1.0, total_size=1, total_downloaded=1,
                                      current_speed=0, combined_throughput=0)
        self.panel._on_progress(stale)      # current_task is None
        self.assertEqual(self.panel.progress_bar.value(), 0)


class LinkStatusTableTest(unittest.TestCase):
    """The per-link table has to describe now, not the start of the download.

    It used to read "active" from "this link completed a segment at some
    point", so when one of two connections dropped its row went on saying
    active at the speed it had died at.
    """

    def setUp(self):
        self.downloader = FakeDownloader()
        self.downloader.health_monitor = None
        self.panel = DownloadPanel(self.downloader, store=scratch_store(self))

    def _links(self, *specs):
        """specs: ("L1", LinkState.UP) as the health monitor currently sees them."""
        links = {name: LinkStatus(name=name, ip_address=f"10.0.0.{i + 1}", state=state)
                 for i, (name, state) in enumerate(specs)}
        calls = []
        self.health_links = links
        self.disabled_calls = calls
        self.downloader.health_monitor = types.SimpleNamespace(
            get_links=lambda: dict(links),
            disabled_calls=calls,
            set_link_disabled=lambda name, disabled: calls.append((name, disabled)))

    def _task(self, *specs):
        """specs: name -> (worker state, seconds since its last byte)."""
        now = time.time()
        task = types.SimpleNamespace(total_downloaded=0, chunks=[])
        task._link_stats = {}
        for name, (state, quiet) in specs:
            task._link_stats[name] = {
                "bytes_downloaded": 8 * 1024 * 1024,
                "segments_completed": 7,          # it really did do work, once
                "current_speed": 4 * 1024 * 1024,
                "last_speed_time": now,
                "last_speed_bytes": 0,
                "state": state,
                "last_byte_ts": now - quiet if quiet is not None else 0.0,
            }
            task.total_downloaded += 8 * 1024 * 1024
        return task

    def _row(self, name):
        return chunk_row(self.panel.chunk_table, name)

    def _box(self, name):
        return self.panel._link_boxes[name]

    def test_a_link_that_went_down_stops_reading_active(self):
        self._links(("L1", LinkState.UP), ("L2", LinkState.DOWN))
        task = self._task(("L1", ("downloading", 0.0)), ("L2", ("parked", 0.0)))

        self.panel._update_chunk_table(task)

        self.assertEqual(self._row("L1")[5], "active")
        self.assertEqual(self._row("L1")[4], "4.0 MB/s")
        self.assertEqual(self._row("L2")[5], "down",
                         "a disconnected link still looked like it was working")
        self.assertEqual(self._row("L2")[4], "0.0 MB/s",
                         "a link that is gone still advertised a speed")

    def test_the_monitor_can_call_a_link_down_before_the_worker_does(self):
        """A worker notices within its poll interval; the row should not wait."""
        self._links(("L1", LinkState.UP), ("L2", LinkState.DOWN))
        task = self._task(("L1", ("downloading", 0.0)), ("L2", ("downloading", 0.0)))

        self.panel._update_chunk_table(task)

        self.assertEqual(self._row("L2")[5], "down")

    def test_a_link_moving_nothing_is_stalled_and_not_advertising_a_speed(self):
        self._links(("L1", LinkState.UP))
        task = self._task(("L1", ("downloading", 30.0)))

        self.panel._update_chunk_table(task)

        row = self._row("L1")
        self.assertEqual(row[5], "stalled")
        self.assertEqual(row[4], "0.0 MB/s", "it kept advertising its old speed")

    def test_an_up_link_with_nothing_to_do_is_idle(self):
        self._links(("L1", LinkState.UP))
        task = self._task(("L1", ("idle", 3.0)))

        self.panel._update_chunk_table(task)

        row = self._row("L1")
        self.assertEqual(row[5], "idle")
        self.assertEqual(row[4], "0.0 MB/s", "it is not transferring anything")

    def test_a_segment_that_died_for_good_shows_on_its_link(self):
        self._links(("L1", LinkState.UP))
        task = self._task(("L1", ("downloading", 0.0)))
        task.chunks = [types.SimpleNamespace(link_name="L1", is_failed=True)]

        self.panel._update_chunk_table(task)

        self.assertEqual(self._row("L1")[5], "failed")

    def test_a_monitor_that_raises_does_not_take_the_tick_with_it(self):
        class Grumpy:
            def get_links(self):
                raise RuntimeError("monitor is having a bad day")

        self.downloader.health_monitor = Grumpy()
        task = self._task(("L1", ("downloading", 0.0)))

        self.panel._update_chunk_table(task)

        self.assertEqual(self._row("L1")[5], "active")

    def test_every_connection_has_a_row_before_anything_downloads(self):
        # The box that keeps a connection off a download has to be reachable
        # before the download starts, not only after that link has been used.
        self._links(("L1", LinkState.UP), ("L2", LinkState.UP))

        self.panel._update_chunk_table(None)

        self.assertEqual(["L1", "L2"], sorted(self.panel._chunk_rows))
        self.assertEqual("idle", self._row("L1")[5])
        self.assertEqual("—", self._row("L1")[3],
                         "it has no share of a file it never touched")
        self.assertTrue(all(box.isChecked()
                            for box in self.panel._link_boxes.values()))

    def test_the_box_in_front_of_the_name_is_the_include_switch(self):
        self._links(("L1", LinkState.UP), ("L2", LinkState.UP))
        self.panel._update_chunk_table(None)
        box = self.panel.chunk_table.cellWidget(
            self.panel._chunk_rows.index("L2"), 0)

        self.assertIs(self._box("L2"), box, "the box is not in the row it belongs to")
        box.setChecked(False)
        self.assertEqual([("L2", True)], self.disabled_calls)

    def test_a_connection_kept_for_something_else_reads_free(self):
        # Not idle, not broken, not failed: kept for the rest of the PC. A row
        # saying anything else sends the user looking for a fault of their own
        # as if it were one the program made.
        self._links(("L1", LinkState.UP), ("L2", LinkState.UP))
        self.health_links["L2"].user_disabled = True
        task = self._task(("L1", ("downloading", 0.0)), ("L2", ("stopped", 0.0)))

        self.panel._update_chunk_table(task)

        self.assertEqual("active", self._row("L1")[5])
        row = self._row("L2")
        self.assertEqual("free", row[5])
        self.assertEqual("8.0 MB", row[2], "what it fetched before is still shown")


class QueueWorkerTest(unittest.TestCase):
    """The worker thread must always end, whatever an item throws."""

    def setUp(self):
        self.downloader = FakeDownloader()
        self.panel = DownloadPanel(self.downloader, store=scratch_store(self))

    def test_an_item_that_raises_does_not_stall_the_queue(self):
        class Exploding(FakeDownloader):
            def run(self, task):
                raise RuntimeError("server vanished during setup")

        self.panel.downloader = Exploding()
        item = QueueItem("http://e/0", "0.bin")
        self.panel._queue_items = [item]
        self.panel._start_queue()

        deadline = 5.0
        while self.panel._queue_running and deadline > 0:
            APP.processEvents()
            import time as _t
            _t.sleep(0.05)
            deadline -= 0.05
            self.panel._rebuild_queue_table()

        self.assertFalse(self.panel._queue_running,
                         "queue still 'running' after its worker crashed")
        self.assertEqual(item.status, QueueItem.FAILED)
        self.assertIn("server vanished", item.error)


class ShutdownWhenDoneTest(unittest.TestCase):
    """The shut-down box must never fire for a queue somebody stopped.

    Nothing here may reach the machine it runs on: the module function that
    runs Windows' shutdown command is replaced with a recorder, so a bug in
    the test cannot power the developer's PC off.
    """

    def setUp(self):
        self.downloader = FakeDownloader()
        self.panel = DownloadPanel(self.downloader, store=scratch_store(self))
        self.shown = []
        self.panel._show_status = (
            lambda message, msecs=8000: self.shown.append(message))
        self.commands = []
        real = mw.run_shutdown
        mw.run_shutdown = lambda *args: self.commands.append(args)
        self.addCleanup(setattr, mw, "run_shutdown", real)

    def _queue(self, *statuses):
        """Put items in the panel's queue with the states given."""
        self.panel._queue_items = [
            QueueItem(f"https://example.test/{i}.bin", f"{i}.bin")
            for i in range(len(statuses))
        ]
        for item, status in zip(self.panel._queue_items, statuses):
            item.status = status
        self.panel._queue_ended_naturally = True

    def _finish(self):
        self.panel._on_queue_finished("Queue finished: 1/1 completed")

    def test_the_box_is_unticked_and_harmless_on_its_own(self):
        self.assertFalse(self.panel.shutdown_check.isChecked(),
                         "the PC would be shut down without being asked")
        self._queue(QueueItem.FINISHED)

        self._finish()

        self.assertEqual([], self.commands)

    def test_a_finished_queue_asks_windows_to_shut_down(self):
        self._queue(QueueItem.FINISHED, QueueItem.FINISHED)
        self.panel.shutdown_check.setChecked(True)

        self._finish()

        self.assertEqual([("/s", "/t", str(mw.SHUTDOWN_GRACE_SECONDS))],
                         self.commands)
        self.assertTrue(self.panel._shutdown_pending)
        self.assertTrue(self.panel.shutdown_check.isChecked(),
                        "unticking is the way to call it off, so it has to stay ticked")
        self.assertIn("shut down", " ".join(self.shown).lower())

    def test_a_queue_stopped_by_hand_never_shuts_down(self):
        self._queue(QueueItem.FINISHED)
        self.panel.shutdown_check.setChecked(True)
        self.panel._queue_ended_naturally = False      # Clear Queue, or a close

        self._finish()

        self.assertEqual([], self.commands)
        self.assertTrue(self.panel.shutdown_check.isChecked(),
                        "the box should stay ticked for the run that was asked for")

    def test_a_run_that_finished_nothing_leaves_the_pc_on(self):
        self._queue(QueueItem.FAILED)
        self.panel.shutdown_check.setChecked(True)

        self._finish()

        self.assertEqual([], self.commands)
        self.assertIn("leaving the PC on", " ".join(self.shown))

    def test_a_failed_item_does_not_keep_the_pc_awake(self):
        # The run is over and something came down. Retrying a single failure
        # beats leaving the machine on all night.
        self._queue(QueueItem.FINISHED, QueueItem.FAILED)
        self.panel.shutdown_check.setChecked(True)

        self._finish()

        self.assertEqual([("/s", "/t", str(mw.SHUTDOWN_GRACE_SECONDS))],
                         self.commands)

    def test_unticking_the_box_cancels_a_shut_down_on_its_way(self):
        self._queue(QueueItem.FINISHED)
        self.panel.shutdown_check.setChecked(True)
        self._finish()
        self.assertEqual(1, len(self.commands))

        self.panel.shutdown_check.setChecked(False)

        self.assertEqual([("/s", "/t", str(mw.SHUTDOWN_GRACE_SECONDS)), ("/a",)],
                         self.commands)
        self.assertFalse(self.panel._shutdown_pending)
        self.assertIn("cancelled", " ".join(self.shown).lower())

    def test_a_second_finished_queue_asks_again(self):
        # While it stays ticked it stays armed, which is what the box says.
        self._queue(QueueItem.FINISHED)
        self.panel.shutdown_check.setChecked(True)
        self._finish()
        self._queue(QueueItem.FINISHED)

        self._finish()

        self.assertEqual(2, len(self.commands))

    def test_a_shut_down_windows_refuses_is_reported(self):
        def refuse(*args):
            raise OSError("no shut-down for you")

        mw.run_shutdown = refuse
        self._queue(QueueItem.FINISHED)
        self.panel.shutdown_check.setChecked(True)

        self._finish()

        self.assertFalse(self.panel._shutdown_pending)
        self.assertTrue(self.panel.shutdown_check.isChecked(),
                        "it should stay armed for the next attempt")
        self.assertIn("would not accept", " ".join(self.shown))


class ConnectionChoiceTest(unittest.TestCase):
    """Which connections a download may bind to, chosen where Start is pressed.

    The reason the setting exists: the PC has more than one connection and the
    one the browser is streaming a film over has to be left alone.
    """

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lf-conn-test-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.monitor = FakeMonitor({
            "Ethernet 2": make_link("Ethernet 2", "192.168.117.2"),
            "Wi-Fi 2": make_link("Wi-Fi 2", "172.20.20.20"),
        })
        self.panel = DownloadPanel(FakeDownloader(), store=scratch_store(self),
                                   health_monitor=self.monitor)
        self.shown = []
        self.panel._show_status = (
            lambda message, msecs=8000: self.shown.append(message))

    def _box(self, name):
        return self.panel._link_boxes[name]

    def _row(self, name):
        return chunk_row(self.panel.chunk_table, name)

    def test_every_connection_offers_itself_ticked(self):
        self.assertEqual(["Ethernet 2", "Wi-Fi 2"], sorted(self.panel._link_boxes))
        self.assertTrue(all(box.isChecked()
                            for box in self.panel._link_boxes.values()))
        self.assertEqual("idle", self._row("Wi-Fi 2")[5])

    def test_unticking_hands_the_connection_back(self):
        self._box("Wi-Fi 2").setChecked(False)
        self.assertEqual([("Wi-Fi 2", True)], self.monitor.disabled_calls)
        self.assertTrue(self.monitor.links["Wi-Fi 2"].user_disabled)
        self.assertEqual("free", self._row("Wi-Fi 2")[5])
        self.assertEqual("idle", self._row("Ethernet 2")[5])

    def test_the_tick_follows_a_change_made_on_the_other_tab(self):
        # The Interfaces tab released it. This tab has to agree with the monitor
        # without writing the state back as though someone had just clicked here.
        self.monitor.links["Wi-Fi 2"].user_disabled = True
        self.monitor.tick()
        self.assertFalse(self._box("Wi-Fi 2").isChecked())
        self.assertEqual([], self.monitor.disabled_calls)

    def test_an_adapter_that_disappears_loses_its_tick(self):
        del self.monitor.links["Wi-Fi 2"]
        self.monitor.tick()
        self.assertEqual(["Ethernet 2"], sorted(self.panel._link_boxes))

    def test_an_adapter_that_arrives_later_is_ticked(self):
        self.monitor.links["USB LAN"] = make_link("USB LAN", "10.10.0.5")
        self.monitor.tick()
        self.assertTrue(self._box("USB LAN").isChecked())

    def test_a_connection_can_be_released_while_a_download_runs(self):
        self.panel._set_controls(True)
        self._box("Wi-Fi 2").setChecked(False)
        self.assertFalse(self._box("Wi-Fi 2").isChecked())
        self.assertEqual([("Wi-Fi 2", True)], self.monitor.disabled_calls)
        self.assertEqual("free", self._row("Wi-Fi 2")[5])

    def test_the_last_connection_stays_while_a_download_runs(self):
        del self.monitor.links["Wi-Fi 2"]
        self.monitor.tick()
        self.panel._set_controls(True)
        box = self._box("Ethernet 2")
        box.setChecked(False)
        self.assertTrue(box.isChecked(), "the tick should have gone back on")
        self.assertEqual([], self.monitor.disabled_calls)
        self.assertIn("only connection in use", " ".join(self.shown))

    def test_a_dead_connection_does_not_count_as_one_still_available(self):
        # Two connections ticked, one of them not answering: releasing the
        # working one would leave the download with nothing to bind to.
        self.monitor.links["Wi-Fi 2"].state = LinkState.DOWN
        self.panel._set_controls(True)
        box = self._box("Ethernet 2")
        box.setChecked(False)
        self.assertTrue(box.isChecked())
        self.assertIn("not answering", " ".join(self.shown))

    def test_the_last_connection_can_still_be_released_while_idle(self):
        self._box("Wi-Fi 2").setChecked(False)
        self._box("Ethernet 2").setChecked(False)
        self.assertEqual(2, len(self.monitor.disabled_calls))
        self.assertEqual("free", self._row("Wi-Fi 2")[5])
        self.assertEqual("free", self._row("Ethernet 2")[5])

    def test_start_refuses_when_nothing_is_ticked(self):
        for link in self.monitor.links.values():
            link.user_disabled = True
        self.panel.url_input.setText("http://127.0.0.1:1/big.bin")
        self.panel.output_path.setText(os.path.join(self.tmp, "big.bin"))
        self.panel._start_queue()
        self.assertFalse(self.panel.queue_running)
        self.assertIn("Every connection is unticked", " ".join(self.shown))

    def test_start_goes_ahead_while_a_connection_is_ticked(self):
        stub_dialogs(self)
        self._box("Wi-Fi 2").setChecked(False)
        self.panel.url_input.setText("http://127.0.0.1:1/big.bin")
        self.panel.output_path.setText(os.path.join(self.tmp, "big.bin"))
        self.panel._start_queue()
        downloader = self.panel.downloader
        deadline = time.time() + 5
        while not downloader.started and time.time() < deadline:
            time.sleep(0.02)
        self.assertEqual(1, len(downloader.started))
        self.panel._set_controls(False)


class SharedConnectionChoiceTest(unittest.TestCase):
    """Two tabs, one setting: what either of them changes, both of them show."""

    def setUp(self):
        self._orig = (mw.HealthMonitor, mw.ParallelDownloader,
                      mw.LoadBalancer, mw.SOCKS5Proxy)
        self.monitor = FakeMonitor({
            "Ethernet 2": make_link("Ethernet 2", "192.168.117.2"),
            "Wi-Fi 2": make_link("Wi-Fi 2", "172.20.20.20"),
        })
        mw.HealthMonitor = lambda *a, **k: self.monitor
        mw.ParallelDownloader = lambda *a, **k: FakeDownloader()
        mw.LoadBalancer = lambda *a, **k: types.SimpleNamespace(
            start=lambda: None, stop=lambda: None)
        mw.SOCKS5Proxy = lambda *a, **k: FakeProxy()
        stub_dialogs(self)
        self.window = mw.MainWindow(store=scratch_store(self))

    def tearDown(self):
        # What MainWindow.closeEvent does, minus the event object.
        self.window.download_panel._shutdown()
        self.window.health_monitor.stop()
        mw.HealthMonitor, mw.ParallelDownloader, mw.LoadBalancer, \
            mw.SOCKS5Proxy = self._orig

    def _interfaces_box(self, name):
        widget = self.window.monitor_widget
        for row in range(widget.table.rowCount()):
            item = widget.table.item(row, 0)
            if item is not None and item.text() == name:
                return widget.table.cellWidget(row, 7)
        return None

    def _both_tabs_show(self):
        """What a monitoring cycle would have done to both tabs."""
        self.monitor.tick()
        self.window.monitor_widget._update_table(self.monitor.get_links())

    def test_the_interfaces_tab_lists_the_connections_ticked(self):
        self._both_tabs_show()
        self.assertTrue(self._interfaces_box("Wi-Fi 2").isChecked())

    def test_unticking_here_shows_over_there(self):
        self._both_tabs_show()
        self._interfaces_box("Wi-Fi 2").setChecked(False)
        self.assertTrue(self.monitor.links["Wi-Fi 2"].user_disabled)
        self.monitor.tick()
        self.assertFalse(
            self.window.download_panel._link_boxes["Wi-Fi 2"].isChecked())

    def test_unticking_there_shows_back_here(self):
        self._both_tabs_show()
        self.window.download_panel._link_boxes["Wi-Fi 2"].setChecked(False)
        self.window.monitor_widget._update_table(self.monitor.get_links())
        self.assertFalse(self._interfaces_box("Wi-Fi 2").isChecked())

    def test_the_interfaces_tab_refuses_the_last_connection_too(self):
        del self.monitor.links["Wi-Fi 2"]
        self._both_tabs_show()
        self.window.download_panel._set_controls(True)   # a download is running
        box = self._interfaces_box("Ethernet 2")
        box.setChecked(False)
        self.assertTrue(box.isChecked())
        self.assertEqual([], self.monitor.disabled_calls)


class MainWindowTest(unittest.TestCase):
    """Construction and shutdown with every background component replaced."""

    def setUp(self):
        self._orig = (mw.HealthMonitor, mw.ParallelDownloader,
                      mw.LoadBalancer, mw.SOCKS5Proxy)
        self.monitor = FakeMonitor()
        self.proxy = FakeProxy()
        mw.HealthMonitor = lambda *a, **k: self.monitor
        mw.ParallelDownloader = lambda *a, **k: FakeDownloader()
        mw.LoadBalancer = lambda *a, **k: types.SimpleNamespace(
            start=lambda: None, stop=lambda: None)
        mw.SOCKS5Proxy = lambda *a, **k: self.proxy
        self.window = mw.MainWindow(store=scratch_store(self))

    def tearDown(self):
        mw.HealthMonitor, mw.ParallelDownloader, mw.LoadBalancer, \
            mw.SOCKS5Proxy = self._orig

    def test_no_proxy_port_is_bound_until_the_mode_asks_for_one(self):
        """The default mode is Download Accelerator: opening a local SOCKS
        server on every start was not what the mode selector said."""
        self.assertFalse(self.proxy.is_running)
        self.assertEqual(self.proxy.starts, 0)
        self.assertTrue(self.monitor.started)
        self.assertIn("Stopped", self.window.proxy_status_label.text())

    def test_mode_and_port_take_effect_on_apply(self):
        self.window.mode_combo.setCurrentText("Both")
        self.window.proxy_port_spin.setValue(1088)
        self.window._apply_settings()
        self.assertTrue(self.proxy.is_running)
        self.assertEqual(self.proxy.port, 1088)

        self.window.proxy_port_spin.setValue(1090)
        self.window._apply_settings()
        self.assertEqual(self.proxy.port, 1090,
                         "the port field only took effect via Restart Proxy")

        self.window.mode_combo.setCurrentText("Download Accelerator (Parallel Segmented)")
        self.window._apply_settings()
        self.assertFalse(self.proxy.is_running)

    def test_a_proxy_that_cannot_bind_does_not_stop_the_window(self):
        self.proxy.bind_fails = True
        self.window.mode_combo.setCurrentText("SOCKS5 Proxy (Multi-WAN Balancing)")
        self.window._apply_proxy_mode(startup=True)
        self.assertFalse(self.proxy.is_running)
        self.assertIn("Warning", self.window.statusBar().currentMessage())

    def test_close_stops_every_component(self):
        accepted = []
        event = types.SimpleNamespace(accept=lambda: accepted.append(True))
        stops = []
        self.window.health_monitor.stop = lambda: stops.append("monitor")
        self.window.load_balancer.stop = lambda: (_ for _ in ()).throw(
            RuntimeError("balancer already down"))
        self.proxy.stop = lambda: stops.append("proxy")

        self.window.closeEvent(event)

        self.assertEqual(stops, ["monitor", "proxy"],
                         "one component raising skipped the next one")
        self.assertEqual(accepted, [True])

    def test_retries_spinbox_does_not_allow_zero(self):
        self.assertGreaterEqual(self.window.max_retries_spin.minimum(), 1)


class SignalWiringTest(unittest.TestCase):
    """Every button has to reach its handler through its signal.

    The tests above call handlers directly, which is precisely what let a
    decorator change a button's effective signature without a single test
    noticing. Here the signal is emitted instead, the way Qt does it.
    """

    def setUp(self):
        self.guard_hits = []
        import importlib
        safe_slot_mod = importlib.import_module("linkfusion.gui.safe_slot")
        self._patches = [mock.patch.object(safe_slot_mod, "report_internal_error",
                                           lambda: self.guard_hits.append(1))]
        self._patches[0].start()
        self.downloader = FakeDownloader()
        self.panel = DownloadPanel(self.downloader, store=scratch_store(self))

    def tearDown(self):
        self.panel._stop_event.set()
        self.panel._generation += 1
        for p in self._patches:
            p.stop()

    def _button(self, label, widget=None):
        for b in (widget or self.panel).findChildren(QPushButton):
            if b.text() == label:
                return b
        self.fail(f"no button labelled {label!r}")

    def _click_widget(self, button):
        button.click()
        APP.processEvents()

    def _click(self, label, widget=None):
        self._click_widget(self._button(label, widget))

    def _wait_for(self, predicate, what, timeout=5.0):
        """Pump the event loop: the worker reports through queued signals."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            APP.processEvents()
            if predicate():
                return True
            time.sleep(0.02)
        self.fail(f"timed out waiting for {what}")

    def assert_no_slot_errors(self):
        self.assertEqual(self.guard_hits, [],
                         "a signal was delivered to a slot that could not "
                         "accept it; the guard swallowed it and the widget "
                         "did nothing")

    def test_browse_button_opens_the_dialog_and_fills_the_path(self):
        picked = os.path.join("d:", "downloads")
        self._patches.append(mock.patch.object(
            mw, "QFileDialog",
            types.SimpleNamespace(getExistingDirectory=lambda *a, **k: picked)))
        self._patches[-1].start()

        self.panel.url_input.setText("http://example.invalid/report.pdf")
        self._click("Browse...")

        self.assert_no_slot_errors()
        self.assertEqual(self.panel.output_path.text(),
                         os.path.join(picked, "report.pdf"))

    def test_browse_button_without_a_url_says_so_instead_of_failing(self):
        picked = os.path.join("d:", "downloads")
        self._patches.append(mock.patch.object(
            mw, "QFileDialog",
            types.SimpleNamespace(getExistingDirectory=lambda *a, **k: picked)))
        self._patches[-1].start()

        self._click("Browse...")
        self.assert_no_slot_errors()

    def test_clear_button_empties_the_inputs(self):
        self.panel.url_input.setText("http://example.invalid/a.bin")
        self.panel.output_path.setText(os.path.join("a", "a.bin"))
        self._click("Clear")
        self.assert_no_slot_errors()
        self.assertEqual(self.panel.url_input.text(), "")
        self.assertEqual(self.panel.output_path.text(), "")

    def test_add_button_queues_the_item(self):
        self.panel.url_input.setText("http://example.invalid/a.bin")
        self.panel.output_path.setText(os.path.join("a", "a.bin"))
        self._click("Add to queue")
        self.assert_no_slot_errors()
        self.assertEqual(len(self.panel._queue_items), 1)

    def test_start_button_processes_the_queue(self):
        self.panel.url_input.setText("http://example.invalid/a.bin")
        self.panel.output_path.setText(os.path.join("a", "a.bin"))
        self._click("Add to queue")
        self._click("Start")

        self.assert_no_slot_errors()
        item = self.panel._queue_items[0]
        self._wait_for(lambda: item.status == QueueItem.FINISHED,
                       "the queued item to finish")
        self.assertEqual(len(self.downloader.started), 1,
                         "the Start button never reached the downloader")
        self._wait_for(lambda: not self.panel._queue_running,
                       "the queue worker to wind down")

    def test_pause_and_cancel_buttons_are_delivered(self):
        """Pause/Resume/Cancel against a download that is really in progress."""
        self.downloader.block_run = True
        self.panel.url_input.setText("http://example.invalid/a.bin")
        self.panel.output_path.setText(os.path.join("a", "a.bin"))
        self._click("Add to queue")
        self._click("Start")

        try:
            self.assertTrue(self.downloader.run_entered.wait(5),
                            "the queue worker never entered the download")
            self._wait_for(lambda: self.panel.current_task is not None,
                           "the running item to become current")
            task = self.panel.current_task

            # The button relabels itself to the next action, so it is held by
            # reference rather than looked up by text each time.
            pause_btn = self._button("Pause")

            self._click_widget(pause_btn)
            self.assert_no_slot_errors()
            self.assertEqual(self.downloader.paused, [task])
            self.assertEqual(pause_btn.text(), "Resume")

            self._click_widget(pause_btn)         # same button, now resuming
            self.assert_no_slot_errors()
            self.assertEqual(self.downloader.resumed, [task])
            self.assertEqual(pause_btn.text(), "Pause")

            self._stub_dialogs("Delete now")
            self._click("Cancel")
            self.assert_no_slot_errors()
            self.assertEqual(self.downloader.cancelled, [(task, True)])
            self.assertTrue(self.panel._cancel_deleted_file)
        finally:
            self.downloader.release.set()
        self._wait_for(lambda: not self.panel._queue_running,
                       "the queue worker to wind down")

    def _stub_dialogs(self, answer=None):
        """Modals block the test; answer them instead."""
        return stub_dialogs(self, answer)

    def test_clear_queue_button_empties_the_queue(self):
        self.panel._queue_items = [QueueItem("http://e/0", "0.bin")]
        self.panel._rebuild_queue_table()
        self._click("Clear Queue")
        self.assert_no_slot_errors()
        self.assertEqual(self.panel._queue_items, [])

    def test_refresh_button_updates_the_interface_table(self):
        monitor = FakeMonitor()
        widget = InterfaceMonitorWidget(monitor)
        try:
            self._click("Refresh", widget)
        finally:
            widget.deleteLater()
        self.assert_no_slot_errors()

    def test_settings_buttons_reach_the_proxy(self):
        orig = (mw.HealthMonitor, mw.ParallelDownloader, mw.LoadBalancer,
                mw.SOCKS5Proxy)
        proxy = FakeProxy()
        mw.HealthMonitor = lambda *a, **k: FakeMonitor()
        mw.ParallelDownloader = lambda *a, **k: FakeDownloader()
        mw.LoadBalancer = lambda *a, **k: types.SimpleNamespace(
            start=lambda: None, stop=lambda: None)
        mw.SOCKS5Proxy = lambda *a, **k: proxy
        try:
            window = mw.MainWindow(store=scratch_store(self))
            try:
                window.mode_combo.setCurrentText("Both")
                window.proxy_port_spin.setValue(1099)
                self._click("Apply Settings", window)
                self.assert_no_slot_errors()
                self.assertTrue(proxy.is_running)
                self.assertEqual(proxy.port, 1099)

                window.proxy_port_spin.setValue(1100)
                self._click("Restart Proxy", window)
                self.assert_no_slot_errors()
                self.assertEqual(proxy.port, 1100)
            finally:
                window._closing = True
                window.close()
        finally:
            mw.HealthMonitor, mw.ParallelDownloader, mw.LoadBalancer, \
                mw.SOCKS5Proxy = orig


class QueuePersistenceTest(unittest.TestCase):
    """What the download list looks like after the program has been closed.

    The complaint these cover: a download was paused, the program was closed,
    and reopening it showed an empty list while the half-finished file sat on
    disk with nothing in the window referring to it.
    """

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="lf-queue-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.downloader = FakeDownloader()

    def _panel(self):
        """A panel opening the saved list in this folder. Calling it again is
        what starting the program again looks like."""
        return DownloadPanel(self.downloader, store=session.Store(folder=self.dir))

    def _add(self, panel, url, name):
        panel.url_input.setText(url)
        panel.output_path.setText(os.path.join(self.dir, name))
        panel._add_to_queue()

    def _row(self, panel, name):
        for i, item in enumerate(panel._queue_items):
            if item.display_name == name:
                return i, item
        self.fail(f"{name} is not in the restored queue: "
                  f"{[i.display_name for i in panel._queue_items]}")

    def _pump(self, seconds=3.0):
        deadline = time.time() + seconds
        while time.time() < deadline:
            APP.processEvents()
            time.sleep(0.01)

    def test_the_list_is_still_there_next_time_the_program_opens(self):
        panel = self._panel()
        self._add(panel, "http://example.invalid/a.bin", "a.bin")
        self._add(panel, "http://example.invalid/b.bin", "b.bin")

        again = self._panel()
        self.assertEqual([i.display_name for i in again._queue_items],
                         ["a.bin", "b.bin"])
        self.assertEqual(again._queue_items[0].url, "http://example.invalid/a.bin")
        self.assertEqual(again.queue_table.rowCount(), 2)

    def test_the_order_it_was_left_in_is_the_order_it_comes_back(self):
        panel = self._panel()
        for name in ("a.bin", "b.bin", "c.bin"):
            self._add(panel, f"http://example.invalid/{name}", name)
        panel._on_move_item(panel._queue_items[2], -1)

        again = self._panel()
        self.assertEqual([i.display_name for i in again._queue_items],
                         ["a.bin", "c.bin", "b.bin"])

    def test_the_same_file_and_url_is_not_queued_twice(self):
        """With the list surviving restarts, re-adding what is already listed
        is an easy mistake — and two rows for one .part is two downloads
        writing one file."""
        panel = self._panel()
        self._add(panel, "http://example.invalid/a.bin", "a.bin")
        self._add(panel, "http://example.invalid/a.bin", "a.bin")
        self.assertEqual(len(panel._queue_items), 1)

    def test_a_part_finished_download_comes_back_paused_with_its_progress(self):
        panel = self._panel()
        self._add(panel, "http://example.invalid/a.bin", "a.bin")
        item = panel._queue_items[0]
        item.total_size = 1000
        item.downloaded = 400
        item.status = QueueItem.DOWNLOADING        # the program was closed here
        panel._save_queue()

        again = self._panel()
        row, restored = self._row(again, "a.bin")
        self.assertEqual(restored.status, QueueItem.PAUSED)
        self.assertEqual(restored.downloaded, 400)
        self.assertEqual(again.queue_table.item(row, 1).text(), QueueItem.PAUSED)
        self.assertIn("40%", again.queue_table.item(row, 2).text())

    def test_a_download_that_never_began_comes_back_queued(self):
        panel = self._panel()
        self._add(panel, "http://example.invalid/a.bin", "a.bin")

        again = self._panel()
        self.assertEqual(again._queue_items[0].status, QueueItem.QUEUED)

    def test_what_is_on_disk_decides_what_a_row_claims(self):
        """The list holds a number from the last progress tick; the record
        beside the bytes says what is really there. The disk wins."""
        save_path = os.path.join(self.dir, "big.bin")
        session.DownloadRecord(url="http://example.invalid/big.bin", save_path=save_path,
                       total_size=1000, ranges=[(0, 249)]).write()
        with open(session.part_path_for(save_path), "wb") as fh:
            fh.write(b"\0" * 250)

        panel = self._panel()
        self._add(panel, "http://example.invalid/big.bin", "big.bin")
        # Saved before any progress tick has run: on its own the list would say
        # nothing had been downloaded, and the file is a quarter full.
        panel._save_queue()

        again = self._panel()
        _, restored = self._row(again, "big.bin")
        self.assertEqual(restored.status, QueueItem.PAUSED)
        self.assertEqual(restored.downloaded, 250)

    def test_a_partial_nothing_records_promises_no_progress(self):
        """Bytes alone are not progress. A .part left by an older build, or by
        a crash before the first record was written, holds an unknown set of
        ranges; claiming credit for it would produce a file of the right size
        that is wrong in the middle."""
        save_path = os.path.join(self.dir, "orphan.bin")
        with open(session.part_path_for(save_path), "wb") as fh:
            fh.write(b"\0" * 500)

        panel = self._panel()
        self._add(panel, "http://example.invalid/orphan.bin", "orphan.bin")

        again = self._panel()
        _, restored = self._row(again, "orphan.bin")
        self.assertEqual(restored.status, QueueItem.QUEUED)
        self.assertEqual(restored.downloaded, 0)

    def test_adding_a_file_that_is_part_way_down_says_what_will_happen(self):
        save_path = os.path.join(self.dir, "big.bin")
        session.DownloadRecord(url="u", save_path=save_path, total_size=1000,
                       ranges=[(0, 499)]).write()
        self.assertIn("50%", self._panel()._partial_note(save_path))

    def test_adding_an_unrecorded_partial_says_it_starts_over(self):
        save_path = os.path.join(self.dir, "orphan.bin")
        with open(session.part_path_for(save_path), "wb") as fh:
            fh.write(b"\0" * 500)
        self.assertIn("downloaded again", self._panel()._partial_note(save_path))

    def test_a_finished_download_is_still_listed_while_its_file_is_there(self):
        """Finished rows are the history of what the program did today; losing
        them at the next start made it look like the download had never run."""
        save_path = os.path.join(self.dir, "done.bin")
        panel = self._panel()
        self._add(panel, "http://example.invalid/done.bin", "done.bin")
        with open(save_path, "wb") as fh:
            fh.write(b"x" * 10)
        item = panel._queue_items[0]
        item.status = QueueItem.FINISHED
        item.total_size = 10
        item.downloaded = 10
        panel._save_queue()

        again = self._panel()
        _, restored = self._row(again, "done.bin")
        self.assertEqual(restored.status, QueueItem.FINISHED)

    def test_a_finished_download_whose_file_was_deleted_offers_it_again(self):
        panel = self._panel()
        self._add(panel, "http://example.invalid/done.bin", "done.bin")
        item = panel._queue_items[0]
        item.status = QueueItem.FINISHED
        item.total_size = 10
        item.downloaded = 10
        panel._save_queue()

        again = self._panel()
        _, restored = self._row(again, "done.bin")
        self.assertEqual(restored.status, QueueItem.QUEUED)
        self.assertEqual(restored.downloaded, 0)

    def test_start_picks_up_what_came_back_paused(self):
        """Restored rows are not decoration: one click on Start continues them,
        and the engine is what decides whether the bytes on disk are usable."""
        first = self._panel()
        self._add(first, "http://example.invalid/a.bin", "a.bin")
        item = first._queue_items[0]
        item.total_size = 1000
        item.downloaded = 400
        item.status = QueueItem.PAUSED
        first._save_queue()

        again = self._panel()
        _, restored = self._row(again, "a.bin")
        self.assertEqual(restored.status, QueueItem.PAUSED)

        again._start_queue()
        self._pump()
        self.assertEqual(len(self.downloader.started), 1,
                         "Start ignored the download that came back paused")
        self.assertEqual(self.downloader.started[0].save_path,
                         os.path.join(self.dir, "a.bin"))
        self.assertEqual(restored.status, QueueItem.FINISHED, restored.error)

    def test_clear_queue_forgets_the_list_but_not_the_bytes(self):
        panel = self._panel()
        save_path = os.path.join(self.dir, "a.bin")
        self._add(panel, "http://example.invalid/a.bin", "a.bin")
        part = session.part_path_for(save_path)
        with open(part, "wb") as fh:
            fh.write(b"data")

        panel._clear_queue()

        again = self._panel()
        self.assertEqual(again._queue_items, [])
        self.assertTrue(os.path.exists(part),
                        "forgetting the list deleted the file it referred to")


class SettingsPersistenceTest(unittest.TestCase):
    """The Settings tab reset itself on every start, so a value chosen once
    for a bad line was quietly back to the default by the next session."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="lf-settings-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self._orig = (mw.HealthMonitor, mw.ParallelDownloader, mw.LoadBalancer,
                      mw.SOCKS5Proxy)
        mw.HealthMonitor = lambda *a, **k: FakeMonitor()
        mw.ParallelDownloader = lambda *a, **k: FakeDownloader()
        mw.LoadBalancer = lambda *a, **k: types.SimpleNamespace(
            start=lambda: None, stop=lambda: None)
        mw.SOCKS5Proxy = lambda *a, **k: FakeProxy()
        self.addCleanup(self._restore)

    def _restore(self):
        mw.HealthMonitor, mw.ParallelDownloader, mw.LoadBalancer, \
            mw.SOCKS5Proxy = self._orig

    def _window(self):
        """A window opening the settings folder. Twice is two sessions."""
        window = mw.MainWindow(store=session.Store(folder=self.dir))
        self.addCleanup(self._close, window)
        return window

    @staticmethod
    def _close(window):
        window._closing = True
        window.close()

    def test_apply_is_what_the_next_session_reads(self):
        window = self._window()
        window.min_chunk_spin.setValue(96)
        window.max_retries_spin.setValue(7)
        window.ping_interval_spin.setValue(5)
        window.throughput_interval_spin.setValue(45)
        window.proxy_port_spin.setValue(1099)
        window._apply_settings()

        again = self._window()
        self.assertEqual(again.min_chunk_spin.value(), 96)
        self.assertEqual(again.max_retries_spin.value(), 7)
        self.assertEqual(again.ping_interval_spin.value(), 5)
        self.assertEqual(again.throughput_interval_spin.value(), 45)
        self.assertEqual(again.proxy_port_spin.value(), 1099)

    def test_the_downloader_starts_with_the_saved_numbers_not_the_widget_defaults(self):
        """Showing 96 MB in a box while the engine cuts segments at 16 is the
        same lie as the box showing 16: the download is what anyone judges."""
        window = self._window()
        window.min_chunk_spin.setValue(42)
        window.max_retries_spin.setValue(9)
        window._apply_settings()

        again = self._window()
        self.assertEqual(again.downloader.segment_size, 42 * 1024 * 1024)
        self.assertEqual(again.downloader.max_retries, 9)

    def test_a_setting_that_is_not_a_number_falls_back_to_the_default(self):
        session.Store(folder=self.dir).save_settings({"segment_size_mb": "a lot"})
        window = self._window()
        self.assertEqual(window.min_chunk_spin.value(),
                         mw.DEFAULT_SEGMENT_SIZE // (1024 * 1024))


if __name__ == "__main__":
    logging_level = os.environ.get("LOG_LEVEL", "WARNING")
    import logging
    logging.basicConfig(level=getattr(logging, logging_level))
    unittest.main(verbosity=2)
