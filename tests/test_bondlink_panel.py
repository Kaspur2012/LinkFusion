"""
BondLink panel tests with a fake client (offscreen Qt).

Run:  python tests\\test_bondlink_panel.py
"""

import os
import sys
import time
import unittest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from PyQt6.QtWidgets import QApplication  # noqa: E402

from unittest.mock import patch  # noqa: E402

from linkfusion import bondlink  # noqa: E402
from linkfusion.bondlink import (  # noqa: E402
    ApiUnavailable, AuthError, TokenMissing, TokenUnreadable,
)
from linkfusion.gui.bondlink_panel import BondLinkPanel  # noqa: E402

APP = None


def setUpModule():
    global APP
    APP = QApplication.instance() or QApplication([])


class FakeClient:
    def __init__(self, state=None, error=None):
        self.state = state or {
            "connected": True, "mode": "speed", "engine": "local",
            "links": [{"name": "Ethernet 2", "status": "up", "rttMs": 0,
                       "rateMbps": 21.9}],
            "bytesUp": 1000, "bytesDown": 2000}
        self.error = error
        self.calls = []
        self.patches = []
        self.config = {
            "apiVersion": 1,
            "config": {
                "engine": "local", "mode": "speed",
                "links": [
                    {"name": "Ethernet 2", "priority": "always", "weight": 67},
                    {"name": "Wi-Fi 2", "priority": "secondary", "weight": 21},
                ],
                "dns": ["1.1.1.1", "9.9.9.9"], "killSwitch": False,
                "tunnelMTU": 1500,
            },
        }

    def get_config(self):
        return self.config

    def patch_config(self, patch):
        self.patches.append(patch)
        return {"ok": True, "applied": list(patch), "restartRequired": []}

    def get_state(self):
        if self.error:
            raise self.error
        return self.state

    def connect(self):
        self.calls.append("connect")
        self.state["enabled"] = True
        self.state["connected"] = True
        return {"ok": True}

    def disconnect(self):
        self.calls.append("disconnect")
        self.state["enabled"] = False
        self.state["connected"] = False
        return {"ok": True}

    def set_mode(self, mode):
        self.calls.append(("mode", mode))
        return {"ok": True}


def make_panel(client, **kwargs):
    panel = BondLinkPanel(client=client, **kwargs)
    return panel


class PanelStateTest(unittest.TestCase):
    def setUp(self):
        # Follow-up polls must not depend on the real BondLink service.
        self._service_patches = [
            patch.object(bondlink, "is_installed", lambda: True),
            patch.object(bondlink, "service_status",
                         lambda name="BondLink": "running"),
            patch.object(bondlink, "speedify_running", lambda: False),
        ]
        for p in self._service_patches:
            p.start()

    def tearDown(self):
        for p in self._service_patches:
            p.stop()

    def test_running_connected_renders_links_and_disables_mode_for_local(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("running", panel.client.state))
        self.assertIn("connected", panel._status_label.text())
        self.assertFalse(panel._connect_btn.isEnabled())
        self.assertTrue(panel._disconnect_btn.isEnabled())
        self.assertFalse(panel._mode_combo.isEnabled())  # local engine
        self.assertTrue(panel._mode_note.isVisibleTo(panel))
        self.assertEqual(panel._link_table.rowCount(), 1)
        self.assertEqual(panel._link_table.item(0, 1).text(), "Ethernet 2")

    def test_running_disconnected_enables_connect(self):
        client = FakeClient()
        client.state["connected"] = False
        panel = make_panel(client)
        panel._on_refresh(("running", client.state))
        self.assertTrue(panel._connect_btn.isEnabled())
        self.assertFalse(panel._disconnect_btn.isEnabled())

    def test_not_installed_hides_controls(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("not_installed", None))
        self.assertFalse(panel._connect_btn.isEnabled())
        self.assertIn("not installed", panel._status_label.text().lower())

    def test_stopped_shows_start(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("stopped", False))
        self.assertTrue(panel._start_btn.isEnabled())
        self.assertFalse(panel._connect_btn.isEnabled())

    def test_api_down_shows_starting_then_error_with_log_path(self):
        panel = make_panel(FakeClient(error=ApiUnavailable("refused")))
        panel._on_refresh(("api_error", ApiUnavailable("refused")))
        self.assertIn("starting", panel._status_label.text().lower())
        panel._api_down_since = time.monotonic() - 25
        panel._on_refresh(("api_error", ApiUnavailable("refused")))
        self.assertIn("not answering", panel._status_label.text())
        self.assertIn(bondlink.DEFAULT_LOG_PATH, panel._message_label.text())

    def test_token_missing_message(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("api_error", TokenMissing("missing")))
        self.assertIn("not there yet", panel._status_label.text())

    def test_token_unreadable_message(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("api_error", TokenUnreadable("denied")))
        self.assertIn("another Windows user", panel._message_label.text())

    def test_auth_error_message(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("api_error", AuthError("rejected")))
        self.assertIn("Restart BondLink", panel._message_label.text())

    def test_poll_does_not_block_on_slow_api(self):
        class SlowClient(FakeClient):
            def get_state(self):
                time.sleep(0.5)
                return super().get_state()

        panel = make_panel(SlowClient())
        with patch.object(bondlink, "is_installed", lambda: True), \
                patch.object(bondlink, "service_status", lambda name="BondLink": "running"):
            started = time.monotonic()
            panel._poll()
            self.assertLess(time.monotonic() - started, 0.2)
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and "connected" not in panel._status_label.text():
                time.sleep(0.05)
                QApplication.processEvents()
        panel.stop()
        self.assertIn("connected", panel._status_label.text())

    def _wait_for(self, predicate, timeout=2.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            QApplication.processEvents()
            if predicate():
                return True
            time.sleep(0.02)
        return predicate()

    def test_failed_start_shows_message_that_survives_next_poll(self):
        panel = make_panel(FakeClient())
        with patch.object(bondlink, "start_service",
                          lambda name="BondLink": (False, "Access is denied", 5)):
            panel._on_start()
            self.assertTrue(self._wait_for(
                lambda: "denied" in panel._action_label.text().lower()))
        self.assertTrue(panel._uac_btn.isVisibleTo(panel))
        panel._on_refresh(("running", panel.client.state))
        self.assertIn("denied", panel._action_label.text().lower())

    def test_uac_retry_repeats_the_failed_stop(self):
        panel = make_panel(FakeClient())
        from PyQt6.QtWidgets import QMessageBox as _QMB
        with patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                   return_value=_QMB.StandardButton.Yes), \
                patch.object(bondlink, "stop_service",
                             side_effect=lambda name="BondLink": (False, "Access is denied", 5)):
            panel._on_stop()
            self.assertTrue(self._wait_for(
                lambda: panel._failed_service_action == "stop"))
        calls = []
        with patch("linkfusion.gui.bondlink_panel.ctypes.windll.shell32.ShellExecuteW",
                   lambda *a: calls.append(a) or 33):
            panel._on_uac_retry()
        self.assertEqual(calls[0][3], "stop BondLink")

    def test_second_action_queues_behind_the_first(self):
        class TrackingClient(FakeClient):
            def __init__(self):
                super().__init__()
                self.active = 0
                self.max_active = 0
                self._lock = __import__("threading").Lock()

            def _track(self, fn):
                with self._lock:
                    self.active += 1
                    self.max_active = max(self.max_active, self.active)
                time.sleep(0.2)
                try:
                    return fn()
                finally:
                    with self._lock:
                        self.active -= 1

            def connect(self):
                return self._track(lambda: FakeClient.connect(self))

            def disconnect(self):
                return self._track(lambda: FakeClient.disconnect(self))

        panel = make_panel(TrackingClient())
        panel._on_connect()
        panel._on_disconnect()  # queued behind connect
        self.assertTrue(self._wait_for(
            lambda: len(panel.client.calls) == 2, timeout=3.0))
        self.assertEqual(panel.client.max_active, 1)
        panel.stop()

    def test_failed_connect_then_success_clears_error(self):
        class FlakyClient(FakeClient):
            def __init__(self):
                super().__init__()
                self.fail_once = True

            def connect(self):
                if self.fail_once:
                    self.fail_once = False
                    raise RuntimeError("boom")
                return super().connect()

        panel = make_panel(FlakyClient())
        panel._on_connect()
        self.assertTrue(self._wait_for(lambda: "boom" in panel._action_label.text()))
        panel._on_connect()
        self.assertTrue(self._wait_for(lambda: panel._action_label.text() == ""))
        panel.stop()

    def test_buttons_fire_through_their_signals(self):
        panel = make_panel(FakeClient())
        panel._set_controls_enabled(True)  # as a poll would
        panel._connect_btn.click()
        self.assertTrue(self._wait_for(lambda: panel.client.calls == ["connect"]))
        panel._disconnect_btn.click()
        self.assertTrue(self._wait_for(
            lambda: panel.client.calls == ["connect", "disconnect"]))
        with patch.object(bondlink, "start_service",
                          side_effect=lambda name="BondLink": (True, "started", 0)) as start, \
                patch.object(bondlink, "stop_service",
                             side_effect=lambda name="BondLink": (True, "stopped", 0)) as stop:
            panel._set_controls_enabled(True)  # stopped state
            panel._start_btn.click()
            self.assertTrue(self._wait_for(lambda: start.called))
            panel._set_controls_enabled(True)  # running state
            from PyQt6.QtWidgets import QMessageBox as _QMB
            with patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                       return_value=_QMB.StandardButton.Yes):
                panel._stop_btn.click()
            self.assertTrue(self._wait_for(lambda: stop.called))
        panel._failed_service_action = "stop"
        panel._uac_btn.setVisible(True)
        calls = []
        with patch("linkfusion.gui.bondlink_panel.ctypes.windll.shell32.ShellExecuteW",
                   lambda *a: calls.append(a) or 33):
            panel._uac_btn.click()
        self.assertEqual(calls[0][3], "stop BondLink")
        panel.stop()

    def test_malformed_state_does_not_raise(self):
        panel = make_panel(FakeClient())
        panel._state = {"connected": True, "engine": "local", "mode": "speed",
                        "bytesUp": 0, "bytesDown": 0}
        panel._render_links([{"name": "X", "status": None,
                              "rttMs": None, "rateMbps": None}])
        self.assertEqual(panel._link_table.rowCount(), 1)

    def test_polls_do_not_overlap(self):
        panel = make_panel(FakeClient())
        calls = []
        original = panel._refresh

        def slow_refresh():
            calls.append(1)
            time.sleep(0.3)
            return original()

        panel._refresh = slow_refresh
        panel._poll()
        panel._poll()  # dropped while the first is running
        self._wait_for(lambda: panel._job is None)
        self.assertEqual(len(calls), 1)
        panel.stop()

    def test_finished_job_is_cleared(self):
        panel = make_panel(FakeClient())
        with patch.object(bondlink, "is_installed", lambda: True), \
                patch.object(bondlink, "service_status", lambda name="BondLink": "running"):
            panel._poll()
            self.assertTrue(self._wait_for(lambda: panel._job is None))
        panel.stop()

    def test_stop_during_slow_call_returns_on_time_and_starts_nothing_new(self):
        class SlowClient(FakeClient):
            def get_state(self):
                time.sleep(1.0)
                return super().get_state()

        panel = make_panel(SlowClient())
        with patch.object(bondlink, "is_installed", lambda: True), \
                patch.object(bondlink, "service_status", lambda name="BondLink": "running"), \
                patch("linkfusion.gui.bondlink_panel.STOP_WAIT_S", 0.2):
            panel._poll()
            first_job = panel._job
            self.assertIsNotNone(first_job)
            started = time.monotonic()
            panel.stop()
            self.assertLess(time.monotonic() - started, 1.0)
            panel._poll()  # must not start a new job
            self.assertIs(panel._job, first_job)

    def test_pending_states_disable_controls(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("pending", "start_pending"))
        self.assertIn("starting", panel._status_label.text().lower())
        self.assertFalse(panel._start_btn.isEnabled())
        panel._on_refresh(("pending", "stop_pending"))
        self.assertIn("stopping", panel._status_label.text().lower())
        self.assertFalse(panel._stop_btn.isEnabled())

    def test_start_disabled_while_speedify_runs(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("stopped", True))
        self.assertFalse(panel._start_btn.isEnabled())
        self.assertIn("Speedify", panel._message_label.text())
        panel._on_refresh(("stopped", False))
        self.assertTrue(panel._start_btn.isEnabled())

    def _running_with_config(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("running", (panel.client.state, panel.client.config)))
        return panel

    def test_config_renders_editable_link_rows(self):
        panel = self._running_with_config()
        self.assertEqual(panel._link_table.rowCount(), 2)
        chk = panel._link_table.cellWidget(0, 0)
        self.assertTrue(chk.isChecked())
        self.assertEqual(panel._link_table.item(0, 1).text(), "Ethernet 2")
        self.assertEqual(panel._link_table.cellWidget(0, 2).currentText(), "always")
        self.assertEqual(panel._link_table.cellWidget(0, 3).value(), 67)
        self.assertTrue(panel._dns_apply_btn.isEnabled())
        self.assertFalse(panel._kill_switch_chk.isEnabled())  # Phase 3
        self.assertFalse(panel._engine_combo.isEnabled())  # Phase 3

    def test_untick_sets_never_and_retick_restores(self):
        panel = self._running_with_config()
        panel._on_link_enabled("Wi-Fi 2", False)
        self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 1))
        sent = {l["name"]: l for l in panel.client.patches[0]["links"]}
        self.assertEqual(sent["Wi-Fi 2"]["priority"], "never")
        panel._on_link_enabled("Wi-Fi 2", True)
        self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 2))
        sent = {l["name"]: l for l in panel.client.patches[1]["links"]}
        self.assertEqual(sent["Wi-Fi 2"]["priority"], "secondary")
        panel.stop()

    def test_last_enabled_link_cannot_be_unticked(self):
        panel = self._running_with_config()
        panel._on_link_enabled("Wi-Fi 2", False)
        self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 1))
        panel._on_link_enabled("Ethernet 2", False)
        self.assertIn("At least one link", panel._action_label.text())
        self.assertEqual(len(panel.client.patches), 1)
        panel.stop()

    def test_dns_apply_patches(self):
        panel = self._running_with_config()
        panel._dns_edit.setText("8.8.8.8, 8.8.4.4")
        panel._on_dns_apply()
        self.assertTrue(self._wait_for(lambda: panel.client.patches == [{"dns": ["8.8.8.8", "8.8.4.4"]}]))
        panel.stop()

    def test_advanced_apply_sends_only_changed_fields(self):
        panel = self._running_with_config()
        panel._mtu_spin.setValue(1400)
        panel._on_advanced_apply()
        self.assertTrue(self._wait_for(lambda: panel.client.patches == [{"tunnelMTU": 1400}]))
        panel.stop()

    def test_patch_restart_required_prompts_and_restarts(self):
        client = FakeClient()
        client.patch_config = lambda patch: {
            "ok": True, "applied": ["tunnelMTU"], "restartRequired": ["tunnelMTU"]}
        panel = make_panel(client)
        panel._on_refresh(("running", (client.state, client.config)))
        panel._mtu_spin.setValue(1400)
        from PyQt6.QtWidgets import QMessageBox as _QMB
        # Mocks must be installed before the job runs: the patch
        # completion shows a modal confirm dialog on the UI thread.
        with patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                   return_value=_QMB.StandardButton.Yes), \
                patch.object(bondlink, "service_status",
                             side_effect=lambda name="BondLink": "stopped"), \
                patch.object(bondlink, "stop_service",
                             side_effect=lambda name="BondLink": (True, "stopped", 0)), \
                patch.object(bondlink, "start_service",
                             side_effect=lambda name="BondLink": (True, "started", 0)) as start:
            panel._on_advanced_apply()
            self.assertTrue(self._wait_for(lambda: start.called, timeout=3.0))
        panel.stop()

    def test_enabled_false_enables_connect_only(self):
        # After Disconnect the gate is off: Connect must be usable.
        client = FakeClient()
        client.state["enabled"] = False
        client.state["connected"] = False
        panel = make_panel(client)
        panel._on_refresh(("running", (client.state, client.config)))
        self.assertTrue(panel._connect_btn.isEnabled())
        self.assertFalse(panel._disconnect_btn.isEnabled())

    def test_enabled_true_disables_connect(self):
        client = FakeClient()
        client.state["enabled"] = True
        panel = make_panel(client)
        panel._on_refresh(("running", (client.state, client.config)))
        self.assertFalse(panel._connect_btn.isEnabled())
        self.assertTrue(panel._disconnect_btn.isEnabled())

    def test_disconnect_then_connect_via_clicks(self):
        panel = make_panel(FakeClient())
        panel._set_controls_enabled(True)
        from PyQt6.QtWidgets import QMessageBox as _QMB
        with patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                   return_value=_QMB.StandardButton.Yes):
            panel._disconnect_btn.click()
        self.assertTrue(self._wait_for(
            lambda: panel.client.calls == ["disconnect"]))
        self.assertTrue(self._wait_for(lambda: panel._connect_btn.isEnabled()))
        panel._connect_btn.click()
        self.assertTrue(self._wait_for(
            lambda: panel.client.calls == ["disconnect", "connect"]))
        panel.stop()

    def test_focused_cell_editor_blocks_rebuild(self):
        panel = self._running_with_config()
        spin = panel._link_table.cellWidget(0, 3)
        with patch.object(QApplication, "focusWidget", staticmethod(lambda: spin)):
            panel._rendered_links_key = None  # force a rebuild attempt
            panel._render_links(panel.client.state["links"], panel.client.config)
            self.assertIs(panel._link_table.cellWidget(0, 3), spin)
        # Once focus leaves, the rebuild happens.
        panel._render_links(panel.client.state["links"], panel.client.config)
        self.assertIsNot(panel._link_table.cellWidget(0, 3), spin)
        panel.stop()

    def test_focused_empty_table_does_not_block_rebuild(self):
        panel = make_panel(FakeClient())
        panel._on_refresh(("stopped", False))
        self.assertEqual(panel._link_table.rowCount(), 0)
        with patch.object(QApplication, "focusWidget",
                          staticmethod(lambda: panel._link_table)):
            panel._on_refresh(("running", (panel.client.state, panel.client.config)))
            self.assertEqual(panel._link_table.rowCount(), 2)
        panel.stop()

    def test_probe_blocked_during_download(self):
        panel = make_panel(FakeClient(), is_downloading=lambda: True)
        panel._on_probe()
        self.assertIn("blocked", panel._action_label.text())
        self.assertIsNone(panel._job)
        panel.stop()

    def test_probe_declined_does_nothing(self):
        panel = make_panel(FakeClient())
        from PyQt6.QtWidgets import QMessageBox as _QMB
        with patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                   return_value=_QMB.StandardButton.No):
            panel._on_probe()
        self.assertIsNone(panel._job)
        panel.stop()

    def test_probe_results_and_apply(self):
        panel = self._running_with_config()
        panel._on_probe_done({"links": [
            {"name": "Ethernet 2", "singleMbps": 30.0, "parallelMbps": 65.0,
             "suggestedWeight": 65},
            {"name": "Wi-Fi 2", "singleMbps": 8.0, "parallelMbps": 20.0,
             "suggestedWeight": 20},
        ]})
        self.assertIn("Ethernet 2", panel._probe_label.text())
        self.assertTrue(panel._probe_apply_btn.isVisibleTo(panel))
        panel._on_probe_apply()
        self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 1))
        patch = panel.client.patches[0]
        self.assertEqual(len(patch["links"]), 2)  # full list, nothing dropped
        by_name = {l["name"]: l for l in patch["links"]}
        self.assertEqual(by_name["Ethernet 2"]["weight"], 65)
        self.assertEqual(by_name["Wi-Fi 2"]["priority"], "secondary")
        panel.stop()

    def test_probe_failed_link_keeps_weight(self):
        panel = self._running_with_config()
        panel._on_probe_done({"links": [
            {"name": "Ethernet 2", "singleMbps": 30.0, "parallelMbps": 65.0,
             "suggestedWeight": 65},
            {"name": "Wi-Fi 2", "singleMbps": 0.0, "parallelMbps": 0.0},
        ]})
        self.assertIn("probe failed", panel._probe_label.text())
        panel._on_probe_apply()
        self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 1))
        by_name = {l["name"]: l for l in panel.client.patches[0]["links"]}
        self.assertEqual(by_name["Wi-Fi 2"]["weight"], 21)  # unchanged
        panel.stop()

    def test_probe_all_failed_hides_apply(self):
        panel = self._running_with_config()
        panel._on_probe_done({"links": [
            {"name": "Ethernet 2", "singleMbps": 0.0, "parallelMbps": 0.0},
        ]})
        self.assertFalse(panel._probe_apply_btn.isVisibleTo(panel))
        panel.stop()

    def test_probe_terminated_by_stop_and_cancel(self):
        class FakeHandle:
            def __init__(self):
                self.terminated = False
            @property
            def running(self):
                return not self.terminated
            def terminate(self):
                self.terminated = True
        panel = make_panel(FakeClient())
        handle = FakeHandle()
        panel._probe_handle = handle
        panel._on_probe_cancel()
        self.assertTrue(handle.terminated)
        handle2 = FakeHandle()
        panel._probe_handle = handle2
        panel.stop()
        self.assertTrue(handle2.terminated)

    def test_probe_cancelled_when_download_starts(self):
        class FakeHandle:
            def __init__(self):
                self.terminated = False
            @property
            def running(self):
                return not self.terminated
            def terminate(self):
                self.terminated = True
        panel = make_panel(FakeClient(), is_downloading=lambda: True)
        handle = FakeHandle()
        panel._probe_handle = handle
        panel._refresh()
        self.assertTrue(handle.terminated)
        panel._on_probe_failed(bondlink.ProbeError("probe cancelled"))
        self.assertEqual(panel._action_label.text(),
                         "Probe stopped because a download started.")
        panel.stop()

    def test_cancel_button_in_layout_and_clickable(self):
        import subprocess
        class SlowProc:
            returncode = 0
            def __init__(self):
                self._terminated = False
            def poll(self):
                return 0 if self._terminated else None
            def communicate(self, timeout=None):
                time.sleep(0.5)
                return ('{"links": [{"name": "Ethernet 2", "singleMbps": 1.0,'
                        ' "parallelMbps": 2.0, "suggestedWeight": 2}]}', "")
            def terminate(self):
                self._terminated = True
            def wait(self, timeout=None):
                return 0
        panel = make_panel(FakeClient())
        from PyQt6.QtWidgets import QMessageBox as _QMB
        with patch.object(bondlink, "start_probe",
                          return_value=bondlink.ProbeHandle(SlowProc())), \
                patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                      return_value=_QMB.StandardButton.Yes):
            panel._on_probe()
            self.assertTrue(panel.isAncestorOf(panel._probe_cancel_btn))
            self.assertTrue(panel._probe_cancel_btn.isVisibleTo(panel))
            panel._probe_cancel_btn.click()
            self.assertTrue(self._wait_for(
                lambda: panel._probe_handle is None, timeout=3.0))
            self.assertEqual(panel._action_label.text(), "Probe cancelled.")
            self.assertTrue(panel._probe_btn.isEnabled())
        panel.stop()

    def test_probe_does_not_block_poll_or_disconnect(self):
        import subprocess
        class SlowProc:
            returncode = 0
            def __init__(self):
                self._done = False
            def poll(self):
                return None if not self._done else 0
            def communicate(self, timeout=None):
                time.sleep(0.3)
                self._done = True
                import json
                return (json.dumps({"links": [
                    {"name": "Ethernet 2", "singleMbps": 1.0,
                     "parallelMbps": 2.0, "suggestedWeight": 2}]}), "")
            def terminate(self):
                self._done = True
            def wait(self, timeout=None):
                return 0
        panel = self._running_with_config()
        with patch.object(bondlink, "start_probe",
                          return_value=bondlink.ProbeHandle(SlowProc())), \
                patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                      return_value=__import__("PyQt6.QtWidgets",
                                              fromlist=["QMessageBox"]).QMessageBox.StandardButton.Yes):
            panel._on_probe()
            self.assertFalse(panel._probe_btn.isEnabled())
            panel._on_probe()  # second click must be ignored
            panel._poll()      # poll still runs while probe is active
            self.assertTrue(self._wait_for(lambda: panel._probe_results is not None, timeout=3.0))
            self.assertTrue(panel._probe_btn.isEnabled())
        panel.stop()

    def test_running_stopped_running_keeps_rows(self):
        panel = self._running_with_config()
        self.assertEqual(panel._link_table.rowCount(), 2)
        panel._on_refresh(("stopped", False))
        self.assertEqual(panel._link_table.rowCount(), 0)
        panel._on_refresh(("running", (panel.client.state, panel.client.config)))
        self.assertEqual(panel._link_table.rowCount(), 2)

    def test_poll_does_not_erase_typed_dns(self):
        panel = self._running_with_config()
        panel._dns_edit.setText("8.8.8.8")
        panel._dns_edit.textEdited.emit("8.8.8.8")  # as typing does
        panel._render_settings(panel.client.config["config"])
        self.assertEqual(panel._dns_edit.text(), "8.8.8.8")

    def test_rejected_patch_reverts_and_shows_server_message(self):
        from linkfusion.bondlink import ApiError
        client = FakeClient()
        client.patch_config = lambda patch: (_ for _ in ()).throw(
            ApiError("at least one link must be enabled", status=400, field="links"))
        panel = make_panel(client)
        panel._on_refresh(("running", (client.state, client.config)))
        panel._on_link_enabled("Wi-Fi 2", False)
        self.assertTrue(self._wait_for(
            lambda: "at least one link" in panel._action_label.text()))
        # Model reverted by the rebuild on the follow-up poll.
        self.assertTrue(self._wait_for(
            lambda: panel._link_model.get("Wi-Fi 2", {}).get("priority") == "secondary",
            timeout=3.0))
        panel.stop()

    def test_two_quick_edits_both_sent(self):
        panel = self._running_with_config()
        panel._on_dns_apply.__self__  # panel exists
        panel._dns_edit.setText("8.8.8.8")
        panel._on_dns_apply()
        panel._mtu_spin.setValue(1400)
        panel._on_advanced_apply()  # queued/merged behind the DNS patch
        self.assertTrue(self._wait_for(lambda: len(panel.client.patches) >= 1, timeout=3.0))
        deadline = time.monotonic() + 3.0
        seen = set()
        while time.monotonic() < deadline and not {"dns", "tunnelMTU"} <= seen:
            for p in panel.client.patches:
                seen.update(p)
            time.sleep(0.02)
            QApplication.processEvents()
        self.assertEqual(seen, {"dns", "tunnelMTU"})
        panel.stop()

    def test_last_link_guard_with_row_zero_disabled(self):
        panel = self._running_with_config()
        panel._on_link_enabled("Ethernet 2", False)  # row 0 off
        self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 1))
        panel._on_link_enabled("Wi-Fi 2", False)  # must not re-tick row 0
        self.assertIn("At least one link", panel._action_label.text())
        self.assertEqual(len(panel.client.patches), 1)
        self.assertFalse(panel._link_table.cellWidget(0, 0).isChecked())
        panel.stop()

    def test_restart_waits_for_stopped(self):
        panel = make_panel(FakeClient())
        statuses = iter(["running", "stop_pending", "stopped"])
        seen = []
        def status(name="BondLink"):
            value = next(statuses, "stopped")
            seen.append(value)
            return value
        with patch.object(bondlink, "stop_service",
                          side_effect=lambda name="BondLink": (True, "stopped", 0)), \
                patch.object(bondlink, "service_status", side_effect=status), \
                patch.object(bondlink, "start_service",
                             side_effect=lambda name="BondLink": (True, "started", 0)) as start:
            panel._restart_service()
            self.assertTrue(self._wait_for(lambda: start.called, timeout=3.0))
            # All three statuses were read before start was called.
            self.assertEqual(seen[:3], ["running", "stop_pending", "stopped"])
        panel.stop()

    def test_rejected_edit_reverts_after_checkbox_focus(self):
        from linkfusion.bondlink import ApiError
        client = FakeClient()
        client.patch_config = lambda patch: (_ for _ in ()).throw(
            ApiError("at least one link must be enabled", status=400, field="links"))
        panel = make_panel(client)
        panel._on_refresh(("running", (client.state, client.config)))
        chk = panel._link_table.cellWidget(1, 0)
        # Offscreen widgets do not take focus; simulate a focused
        # cell editor by making focusWidget() report it, and keep
        # the patch active through the reverting refresh.
        with patch.object(QApplication, "focusWidget", staticmethod(lambda: chk)):
            panel._on_link_enabled("Wi-Fi 2", False)
            self.assertTrue(self._wait_for(
                lambda: panel._link_model.get("Wi-Fi 2", {}).get("priority") == "secondary",
                timeout=3.0))
        panel.stop()

    def test_declined_restart_does_not_reprompt(self):
        panel = self._running_with_config()
        def fake_patch(patch):
            panel.client.patches.append(patch)
            # The real daemon reports pending restarts on every reply.
            return {"ok": True, "applied": list(patch),
                    "restartRequired": ["tunnelMTU"]}
        panel.client.patch_config = fake_patch
        panel._mtu_spin.setValue(1400)
        from PyQt6.QtWidgets import QMessageBox as _QMB
        with patch("linkfusion.gui.bondlink_panel.QMessageBox.question",
                   return_value=_QMB.StandardButton.No) as question:
            panel._on_advanced_apply()
            self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 1))
            # A later link edit must not reopen the restart dialog.
            panel._on_link_priority("Wi-Fi 2", "backup")
            self.assertTrue(self._wait_for(lambda: len(panel.client.patches) == 2))
            self.assertTrue(self._wait_for(lambda: panel._job is None))
            self.assertEqual(question.call_count, 1)
        panel.stop()


if __name__ == "__main__":
    unittest.main()
