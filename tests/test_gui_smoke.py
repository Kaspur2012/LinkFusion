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
import subprocess
import sys
import textwrap
import types
import unittest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from PyQt6.QtWidgets import QApplication  # noqa: E402

import linkfusion.gui.main_window as mw  # noqa: E402
from linkfusion.gui.main_window import (  # noqa: E402
    DownloadPanel, InterfaceMonitorWidget, QueueItem, ThroughputGraph,
)
from linkfusion.models import LinkStatus, LinkState  # noqa: E402

APP = None


def setUpModule():
    global APP
    APP = QApplication.instance() or QApplication([])


# --------------------------------------------------------------------- fakes

class FakeMonitor:
    """Stands in for HealthMonitor: no threads, no ICMP."""

    def __init__(self):
        self.check_interval = 5
        self.throughput_interval = 30
        self.disabled_calls = []
        self._callback = None
        self.started = False
        self.stopped = False

    def start(self):
        self.started = True

    def stop(self):
        self.stopped = True

    def on_update(self, callback):
        self._callback = callback

    def get_links(self):
        return {}

    def discover_and_init(self):
        pass

    def set_link_disabled(self, name, disabled):
        self.disabled_calls.append((name, disabled))


class FakeDownloader:
    """Stands in for ParallelDownloader: records calls, does no I/O."""

    def __init__(self):
        self.max_retries = 3
        self.segment_size = 16 * 1024 * 1024
        self.cancelled = []
        self.callbacks = {}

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
        return types.SimpleNamespace(url=url, save_path=save_path,
                                     status="downloading")

    def run(self, task):
        return task

    def cancel(self, task, delete_file=True):
        self.cancelled.append((task, delete_file))
        task.status = "cancelled"

    def pause(self, task):
        return False

    def resume(self, task):
        return False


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
        self.panel = DownloadPanel(self.downloader)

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
        items = [QueueItem("http://e/0", "0.bin"), QueueItem("http://e/1", "1.bin")]
        keep = items[1]
        self.panel._queue_items = list(items)
        self.panel._current_item = items[0]
        task = self.panel.current_task = self.downloader.create_task("u", "0.bin")

        self.panel._on_delete_item(items[0])

        self.assertEqual(self.panel._queue_items, [keep])
        self.assertEqual(self.downloader.cancelled, [(task, True)])
        self.assertIsNone(self.panel._current_item)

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


class QueueWorkerTest(unittest.TestCase):
    """The worker thread must always end, whatever an item throws."""

    def setUp(self):
        self.downloader = FakeDownloader()
        self.panel = DownloadPanel(self.downloader)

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
        self.window = mw.MainWindow()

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


if __name__ == "__main__":
    logging_level = os.environ.get("LOG_LEVEL", "WARNING")
    import logging
    logging.basicConfig(level=getattr(logging, logging_level))
    unittest.main(verbosity=2)
