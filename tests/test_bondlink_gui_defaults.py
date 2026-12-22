"""
Phase 0 GUI defaults: with no saved settings the throughput spinbox and
the health monitor both use 300 s; with a saved 30, both use 30.

Run:  python tests\\test_bondlink_gui_defaults.py
Needs PyQt6; the offscreen platform plugin is selected automatically.
"""

import os
import shutil
import sys
import tempfile
import unittest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from PyQt6.QtWidgets import QApplication  # noqa: E402

import linkfusion.gui.main_window as mw  # noqa: E402
from linkfusion import session  # noqa: E402

APP = None


def setUpModule():
    global APP
    APP = QApplication.instance() or QApplication([])


class ThroughputDefaultGuiTest(unittest.TestCase):
    def _make_window(self, saved=None):
        folder = tempfile.mkdtemp(prefix="lf-bondlink-gui-")
        self.addCleanup(shutil.rmtree, folder, True)
        store = session.Store(folder=folder)
        if saved is not None:
            store.save_settings(saved)
        window = mw.MainWindow(store=store)
        self.addCleanup(window.close)
        return window

    def test_no_saved_settings_defaults_to_300(self):
        window = self._make_window()
        self.assertEqual(window.throughput_interval_spin.value(), 300)
        self.assertEqual(window.health_monitor.throughput_interval, 300)

    def test_saved_30_still_applies(self):
        window = self._make_window(saved={"throughput_interval": 30})
        self.assertEqual(window.throughput_interval_spin.value(), 30)
        self.assertEqual(window.health_monitor.throughput_interval, 30)


if __name__ == "__main__":
    unittest.main()
