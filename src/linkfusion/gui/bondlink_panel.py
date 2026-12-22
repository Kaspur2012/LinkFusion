"""BondLink tab: status, connect/disconnect, mode, service start/stop.

Every client call runs on a daemon worker thread that emits signals,
so a slow or dead control API never freezes the window and shutdown
never destroys a running thread. Polling is 2 s while the tab is
visible, 10 s otherwise. One job at a time: a poll that arrives while
one is running is skipped, and a button action waits behind it (only
one can wait; the last click wins).
"""

import ctypes
import logging
import threading
import time

from PyQt6.QtCore import QObject, QTimer, pyqtSignal
from PyQt6.QtWidgets import (
    QApplication, QCheckBox, QComboBox, QHBoxLayout, QLabel, QLineEdit,
    QMessageBox,
    QPushButton, QSpinBox, QTableWidget, QTableWidgetItem, QVBoxLayout,
    QWidget,
)

from linkfusion import bondlink
from linkfusion.bondlink import (
    ApiError, ApiUnavailable, AuthError, BondLinkClient,
    TokenMissing, TokenUnreadable,
)
from linkfusion.gui.safe_slot import safe_slot

logger = logging.getLogger(__name__)

ACTIVE_POLL_MS = 2000
IDLE_POLL_MS = 10000
STARTING_GRACE_S = 20.0
STOP_WAIT_S = 6.0
MODES = ("speed", "streaming", "redundant")
PRIORITIES = ("always", "secondary", "backup")


class JobSignals(QObject):
    done = pyqtSignal(object)
    failed = pyqtSignal(Exception)


class BondLinkPanel(QWidget):
    def __init__(self, client=None, parent=None, is_downloading=None):
        super().__init__(parent)
        self._is_downloading = is_downloading or (lambda: False)
        self.client = client or BondLinkClient()
        self._probe_results = None
        self._probe_handle = None
        self._probe_cancel_reason = None
        self._probe_signals = JobSignals()
        self._probe_signals.done.connect(self._on_probe_done)
        self._probe_signals.failed.connect(self._on_probe_failed)
        self._active = False
        self._closing = False
        self._job = None  # current worker thread, if any
        self._pending = None  # (fn, on_done) queued behind the current job
        self._state = None
        self._config = None  # last GET /api/config payload, if any
        self._config_404 = False  # GET /api/config said 404 (old bondd)
        self._link_model = {}  # name -> {"priority":..., "weight":...}
        self._prev_priority = {}  # remembered priority when unticking a link
        self._rendered_links_key = None
        self._dns_dirty = False  # user typed DNS not yet applied
        self._advanced_dirty = False  # user changed Advanced not yet applied
        self._patch_outstanding = False
        self._patch_fields = set()
        self._pending_patch = {}  # edits merged while a patch runs
        self._force_rebuild = False  # ignore focus after a failed patch
        self._api_down_since = None
        self._failed_service_action = None  # "start" or "stop" for the UAC retry

        self._status_label = QLabel("BondLink: checking…")
        self._status_label.setWordWrap(True)

        self._connect_btn = QPushButton("Connect")
        self._disconnect_btn = QPushButton("Disconnect")
        self._start_btn = QPushButton("Start BondLink")
        self._stop_btn = QPushButton("Stop BondLink")
        self._connect_btn.clicked.connect(self._on_connect)
        self._disconnect_btn.clicked.connect(self._on_disconnect)
        self._start_btn.clicked.connect(self._on_start)
        self._stop_btn.clicked.connect(self._on_stop)
        self._uac_btn = QPushButton("Retry as administrator (UAC prompt)")
        self._uac_btn.clicked.connect(self._on_uac_retry)
        self._uac_btn.setVisible(False)

        self._mode_combo = QComboBox()
        self._mode_combo.addItems(MODES)
        self._mode_combo.currentTextChanged.connect(self._on_mode_changed)
        self._mode_note = QLabel("Mode is not used by the local engine.")
        self._mode_note.setVisible(False)

        self._link_table = QTableWidget(0, 6)
        self._link_table.setHorizontalHeaderLabels(
            ["Enabled", "Link", "Priority", "Weight", "Status", "Rate (Mbps)"])
        self._link_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self._settings_note = QLabel("")
        self._settings_note.setWordWrap(True)

        # DNS settings.
        self._dns_edit = QLineEdit()
        self._dns_edit.setPlaceholderText("1.1.1.1, 9.9.9.9")
        self._dns_edit.textEdited.connect(lambda _text: setattr(self, "_dns_dirty", True))
        self._dns_apply_btn = QPushButton("Apply DNS")
        self._dns_apply_btn.clicked.connect(self._on_dns_apply)
        dns_row = QHBoxLayout()
        dns_row.addWidget(QLabel("DNS servers:"))
        dns_row.addWidget(self._dns_edit, 1)
        dns_row.addWidget(self._dns_apply_btn)

        # Advanced settings.
        # Relay engine and kill switch stay disabled until the relay
        # engine is proven on real Windows (Phase 3); the kill
        # switch would also block LinkFusion's own downloads.
        self._engine_combo = QComboBox()
        self._engine_combo.addItems(("local", "relay"))
        self._engine_combo.setEnabled(False)
        self._mtu_spin = QSpinBox()
        self._mtu_spin.setRange(576, 9000)
        self._mtu_spin.setValue(1500)
        self._mtu_spin.valueChanged.connect(lambda _v: setattr(self, "_advanced_dirty", True))
        self._kill_switch_chk = QCheckBox("Kill switch")
        self._kill_switch_chk.setEnabled(False)
        self._advanced_apply_btn = QPushButton("Apply Advanced")
        self._advanced_apply_btn.clicked.connect(self._on_advanced_apply)
        self._advanced_note = QLabel(
            "Relay engine and kill switch are disabled until the relay engine is proven.")
        self._advanced_note.setWordWrap(True)
        advanced_row = QHBoxLayout()
        advanced_row.addWidget(QLabel("Engine:"))
        advanced_row.addWidget(self._engine_combo)
        advanced_row.addWidget(QLabel("MTU:"))
        advanced_row.addWidget(self._mtu_spin)
        advanced_row.addWidget(self._kill_switch_chk)
        advanced_row.addWidget(self._advanced_apply_btn)
        self._pending_label = QLabel("")
        self._pending_label.setWordWrap(True)
        self._restart_btn = QPushButton("Restart now")
        self._restart_btn.clicked.connect(self._on_restart_now)
        self._restart_btn.setVisible(False)

        self._bytes_label = QLabel("")
        self._message_label = QLabel("")
        self._message_label.setWordWrap(True)
        self._action_label = QLabel("")
        self._action_label.setWordWrap(True)

        controls = QHBoxLayout()
        controls.addWidget(self._connect_btn)
        controls.addWidget(self._disconnect_btn)
        controls.addWidget(self._start_btn)
        controls.addWidget(self._stop_btn)
        controls.addWidget(self._uac_btn)
        controls.addWidget(QLabel("Mode:"))
        controls.addWidget(self._mode_combo)
        controls.addWidget(self._mode_note)

        layout = QVBoxLayout(self)
        layout.addWidget(self._status_label)
        layout.addLayout(controls)
        layout.addWidget(self._link_table)
        layout.addWidget(self._settings_note)
        layout.addLayout(dns_row)
        layout.addLayout(advanced_row)
        layout.addWidget(self._advanced_note)
        pending_row = QHBoxLayout()
        pending_row.addWidget(self._pending_label, 1)
        pending_row.addWidget(self._restart_btn)
        layout.addLayout(pending_row)
        probe_row = QHBoxLayout()
        self._probe_btn = QPushButton("Probe links")
        self._probe_btn.clicked.connect(self._on_probe)
        self._probe_cancel_btn = QPushButton("Cancel probe")
        self._probe_cancel_btn.clicked.connect(self._on_probe_cancel)
        self._probe_cancel_btn.setVisible(False)
        self._probe_apply_btn = QPushButton("Apply probe weights")
        self._probe_apply_btn.clicked.connect(self._on_probe_apply)
        self._probe_apply_btn.setVisible(False)
        probe_row.addWidget(self._probe_btn)
        probe_row.addWidget(self._probe_cancel_btn)
        probe_row.addWidget(self._probe_apply_btn)
        probe_row.addStretch(1)
        layout.addLayout(probe_row)
        self._probe_label = QLabel("")
        self._probe_label.setWordWrap(True)
        layout.addWidget(self._probe_label)
        layout.addWidget(self._bytes_label)
        layout.addWidget(self._message_label)
        layout.addWidget(self._action_label)
        layout.addStretch(1)
        self._set_settings_enabled(False)

        self._timer = QTimer(self)
        self._timer.timeout.connect(self._poll)
        self._set_controls_enabled(False)

    # -- lifecycle ---------------------------------------------------------

    def set_active(self, active):
        """Called by MainWindow when the tab gains/loses focus."""
        if self._closing:
            return
        self._active = active
        if active:
            self._timer.start(ACTIVE_POLL_MS)
            self._poll()
        else:
            self._timer.start(IDLE_POLL_MS)

    def stop(self):
        """Stop polling and wait briefly for an in-flight job.

        One overall deadline: a slow API read (5 s) or sc.exe (30 s)
        must not hang shutdown, and a job that outlives the wait is a
        daemon thread that finishes on its own instead of being
        destroyed.
        """
        self._closing = True
        if self._probe_handle is not None:
            self._probe_handle.terminate()
        self._pending = None
        self._timer.stop()
        job = self._job
        if job is not None and job.is_alive():
            job.join(timeout=STOP_WAIT_S)

    # -- job runner ---------------------------------------------------------

    def _run(self, fn, on_done=None, queue=True):
        if self._closing:
            return
        if self._job is not None:
            # One job at a time (a finished thread's result may still be
            # in flight, so presence alone counts). Polls are dropped;
            # actions queue.
            if queue and on_done is not None:
                self._pending = (fn, on_done)
            return
        self._start_job(fn, on_done)

    def _start_job(self, fn, on_done):
        signals = JobSignals()

        def target():
            try:
                result = fn()
            except Exception as exc:  # noqa: BLE001 - forwarded to the panel
                signals.failed.emit(exc)
            else:
                signals.done.emit(result)

        thread = threading.Thread(target=target, daemon=True,
                                  name="bondlink-job")
        self._job = thread
        signals.done.connect(lambda result: self._on_job_done(result, on_done))
        signals.failed.connect(self._on_job_failed)
        thread.start()

    @safe_slot
    def _on_job_done(self, result, on_done):
        self._job = None
        if self._closing:
            return
        try:
            if on_done is not None:
                on_done(result)
        finally:
            self._drain_pending()
            if self._pending_patch:
                pending, self._pending_patch = self._pending_patch, {}
                self._run_patch(pending)

    @safe_slot
    def _on_job_failed(self, exc):
        self._job = None
        if self._closing:
            return
        try:
            self._action_label.setText(str(exc))
            if self._patch_outstanding:
                # A rejected patch must not leave false values on
                # screen: force a rebuild (ignoring focus) and poll.
                # Keep the user's typed DNS/MTU: clearing their
                # dirty flags would wipe the entry.
                self._patch_outstanding = False
                self._force_rebuild = True
                self._rendered_links_key = None
                self._poll()
        finally:
            self._drain_pending()

    def _drain_pending(self):
        if self._pending is not None and not self._closing:
            fn, on_done = self._pending
            self._pending = None
            # Go through _run so a job started by on_done wins and this
            # one queues behind it instead of running alongside.
            self._run(fn, on_done)

    # -- polling -----------------------------------------------------------

    @safe_slot
    def _poll(self):
        self._run(self._refresh, on_done=self._on_refresh, queue=False)

    def _refresh(self):
        """Runs on a worker thread. Returns (kind, payload)."""
        handle = self._probe_handle  # worker thread: copy before touching
        if handle is not None and handle.running and self._is_downloading():
            self._probe_cancel_reason = "download"
            handle.terminate()
        if not bondlink.is_installed():
            return ("not_installed", None)
        status = bondlink.service_status()
        if status == "running":
            try:
                state = self.client.get_state()
            except (ApiUnavailable, TokenMissing, TokenUnreadable,
                    AuthError, ApiError) as exc:
                return ("api_error", exc)
            # Settings are best-effort: an old bondd (404) or a
            # transient error must not hide status.
            try:
                cfg = self.client.get_config()
                self._config_404 = False
            except ApiError as exc:
                cfg = None
                self._config_404 = exc.status == 404
            except (ApiUnavailable, TokenMissing, TokenUnreadable, AuthError):
                cfg = None
            return ("running", (state, cfg))
        if status in ("start_pending", "stop_pending"):
            return ("pending", status)
        # Stopped (or unknown with the service present): decide the
        # Speedify guard here, off the UI thread.
        return ("stopped", bondlink.speedify_running())

    @safe_slot
    def _on_refresh(self, result):
        kind, payload = result
        if kind == "not_installed":
            self._api_down_since = None
            self._state = None
            self._rendered_links_key = None
            self._show("BondLink is not installed.", controls=False)
            self._message_label.setText(
                "Run BondLink's install.ps1 as administrator and this tab "
                "will manage it.")
            self._render_links(None)
            return
        if kind == "pending":
            self._api_down_since = None
            self._state = None
            self._rendered_links_key = None
            self._show("BondLink is starting…" if payload == "start_pending"
                       else "BondLink is stopping…", controls=True)
            self._set_controls_enabled(False)
            self._message_label.setText("")
            self._render_links(None)
            return
        if kind == "stopped":
            self._api_down_since = None
            self._state = None
            self._rendered_links_key = None
            self._show("BondLink service is stopped.", controls=True)
            self._connect_btn.setEnabled(False)
            self._disconnect_btn.setEnabled(False)
            self._start_btn.setEnabled(not payload)  # payload: Speedify running
            self._stop_btn.setEnabled(False)
            self._mode_combo.setEnabled(False)
            self._message_label.setText(
                "Speedify is running. Stop it first — BondLink will not "
                "do that for you." if payload else "")
            self._render_links(None)
            return
        if kind == "api_error":
            self._render_api_error(payload)
            return
        if isinstance(payload, tuple):
            state, cfg = payload
        else:  # tests and older callers pass the state dict alone
            state, cfg = payload, None
        self._state = state
        self._config = cfg
        self._api_down_since = None
        # `enabled` is the user gate (set by Connect/Disconnect).
        # Daemons that predate the field report no gate, so fall
        # back to `connected` there. Connect re-enables a stopped
        # gate; Disconnect disables it.
        connected = bool(state.get("connected"))
        enabled = bool(state.get("enabled", connected))
        engine = state.get("engine", "")
        self._show(
            f"BondLink: {'connected' if connected else 'disconnected'} "
            f"({engine} engine, {state.get('mode', '?')} mode)",
            controls=True)
        self._connect_btn.setEnabled(not enabled)
        self._disconnect_btn.setEnabled(enabled)
        self._start_btn.setEnabled(False)
        self._stop_btn.setEnabled(True)
        # The local engine ignores mode; only relay mode uses it.
        local = engine == "local"
        self._mode_combo.setEnabled(connected and not local)
        self._mode_note.setVisible(local)
        if self._mode_combo.currentText() != state.get("mode", ""):
            self._mode_combo.blockSignals(True)
            self._mode_combo.setCurrentText(state.get("mode", "speed"))
            self._mode_combo.blockSignals(False)
        self._message_label.setText("")
        self._render_links(state.get("links"), cfg)

    def _render_api_error(self, exc):
        self._connect_btn.setEnabled(False)
        self._disconnect_btn.setEnabled(False)
        self._start_btn.setEnabled(False)
        self._stop_btn.setEnabled(True)
        self._mode_combo.setEnabled(False)
        if isinstance(exc, ApiUnavailable):
            if self._api_down_since is None:
                self._api_down_since = time.monotonic()
            if time.monotonic() - self._api_down_since < STARTING_GRACE_S:
                self._show("BondLink is running; control API is starting…",
                           controls=True)
                self._message_label.setText("")
            else:
                self._show("BondLink is running but its control API is not answering.",
                           controls=True)
                self._message_label.setText(
                    f"See {bondlink.DEFAULT_LOG_PATH} for the daemon log.")
        elif isinstance(exc, TokenMissing):
            self._show("BondLink is running, but its token file is not there yet.",
                       controls=True)
            self._message_label.setText("This can happen briefly on first start.")
        elif isinstance(exc, TokenUnreadable):
            self._show("BondLink is running, but its token is unreadable.",
                       controls=True)
            self._message_label.setText("Installed by another Windows user?")
        elif isinstance(exc, AuthError):
            self._show("BondLink is running, but the control API rejects the token.",
                       controls=True)
            self._message_label.setText("Restart BondLink to refresh the token.")
        else:
            self._show("BondLink control API error.", controls=True)
            self._message_label.setText(str(exc))
        self._render_links(None)

    def _render_links(self, links, cfg=None):
        """Render the link table. With a config, rows are editable
        (enabled/priority/weight); the table rebuilds only when the
        config shape changes, so polls don't disturb mid-edit state.
        Status/rate cells update in place every poll."""
        self._bytes_label.setText("")
        if self._state:
            self._bytes_label.setText(
                f"↑ {self._state.get('bytesUp', 0) / 1e6:.1f} MB   "
                f"↓ {self._state.get('bytesDown', 0) / 1e6:.1f} MB")
        if not links and not cfg:
            self._link_table.setRowCount(0)
            self._rendered_links_key = None
            self._pending_label.setText("")
            self._restart_btn.setVisible(False)
            self._set_settings_enabled(False)
            return
        cfg_links = (cfg.get("config", {}).get("links") if isinstance(cfg, dict) else None)
        if cfg_links:
            key = tuple((l.get("name"), l.get("priority"), l.get("weight"))
                        for l in cfg_links)
            # Don't rebuild under the user's feet: while a cell editor
            # has focus or a patch is outstanding, the saved values
            # would clobber the edit being made.
            focus = QApplication.focusWidget()
            # isAncestorOf covers the cell editors (they live under
            # the table's viewport); the table itself is excluded,
            # since its focus after a service stop must not block a
            # rebuild.
            in_table = focus is not None and focus is not self._link_table \
                and self._link_table.isAncestorOf(focus)
            if key != self._rendered_links_key and not self._patch_outstanding \
                    and not self._pending_patch and (self._force_rebuild or not in_table):
                self._force_rebuild = False
                self._rendered_links_key = key
                self._rebuild_link_table(cfg_links)
            self._set_settings_enabled(True)
            self._render_settings(cfg.get("config", {}))
            self._render_pending(cfg)
        else:
            self._set_settings_enabled(False)
            if self._rendered_links_key != "state":
                self._rendered_links_key = "state"
                self._link_table.setRowCount(0)
                for link in links or []:
                    row = self._link_table.rowCount()
                    self._link_table.insertRow(row)
                    self._link_table.setItem(row, 1, QTableWidgetItem(link.get("name", "")))
                    self._link_table.setItem(row, 4, QTableWidgetItem(link.get("status", "")))
                    self._link_table.setItem(row, 5,
                                             QTableWidgetItem(f"{link.get('rateMbps') or 0.0:.2f}"))
        # Live status/rate by name, regardless of build path.
        by_name = {link.get("name"): link for link in (links or [])}
        for row in range(self._link_table.rowCount()):
            if cfg_links:
                names = list(self._link_model)
                if row >= len(names):
                    break
                name = names[row]
            else:
                name_item = self._link_table.item(row, 1)
                if name_item is None:
                    continue
                name = name_item.text()
            if name in by_name:
                self._link_table.setItem(row, 4, QTableWidgetItem(by_name[name].get("status", "")))
                self._link_table.setItem(row, 5,
                                         QTableWidgetItem(f"{by_name[name].get('rateMbps') or 0.0:.2f}"))

    def _rebuild_link_table(self, cfg_links):
        self._link_table.setRowCount(0)
        self._link_model = {}
        for link in cfg_links:
            name = link.get("name", "")
            priority = link.get("priority", "always")
            enabled = priority != "never"
            if not enabled:
                self._prev_priority.setdefault(name, "always")
            self._link_model[name] = {"priority": priority,
                                      "weight": link.get("weight", 1)}
            row = self._link_table.rowCount()
            self._link_table.insertRow(row)
            chk = QCheckBox()
            chk.setChecked(enabled)
            chk.toggled.connect(lambda checked, n=name: self._on_link_enabled(n, checked))
            self._link_table.setCellWidget(row, 0, chk)
            self._link_table.setItem(row, 1, QTableWidgetItem(name))
            combo = QComboBox()
            combo.addItems(PRIORITIES)
            shown = priority if enabled else self._prev_priority.get(name, "always")
            combo.setCurrentText(shown)
            combo.setEnabled(enabled)
            combo.currentTextChanged.connect(
                lambda text, n=name: self._on_link_priority(n, text))
            self._link_table.setCellWidget(row, 2, combo)
            spin = QSpinBox()
            spin.setRange(1, 100)
            spin.setValue(link.get("weight", 1))
            spin.setEnabled(enabled)
            spin.editingFinished.connect(lambda n=name: self._on_link_weight(n))
            self._link_table.setCellWidget(row, 3, spin)
            self._link_table.setItem(row, 4, QTableWidgetItem(""))
            self._link_table.setItem(row, 5, QTableWidgetItem(""))

    def _render_settings(self, config):
        self._settings_note.setText(
            "Link changes apply to new connections only. "
            "Unticking a link sets it to never.")
        if not self._dns_dirty and \
                self._dns_edit.text() != ", ".join(config.get("dns", [])):
            self._dns_edit.setText(", ".join(config.get("dns", [])))
        if not self._advanced_dirty:
            self._engine_combo.blockSignals(True)
            self._mtu_spin.blockSignals(True)
            self._engine_combo.setCurrentText(config.get("engine", "local"))
            self._mtu_spin.setValue(config.get("tunnelMTU", 1500))
            self._engine_combo.blockSignals(False)
            self._mtu_spin.blockSignals(False)
            self._kill_switch_chk.setChecked(bool(config.get("killSwitch")))
        # Engine and kill switch stay disabled (see __init__).

    def _render_pending(self, cfg):
        restart = (cfg or {}).get("restartRequired") or []
        if restart:
            self._pending_label.setText(
                "Saved settings pending restart: " + ", ".join(restart) + ".")
            self._restart_btn.setVisible(True)
        else:
            self._pending_label.setText("")
            self._restart_btn.setVisible(False)

    def _set_settings_enabled(self, enabled):
        for widget in (self._dns_edit, self._dns_apply_btn,
                       self._engine_combo, self._mtu_spin,
                       self._kill_switch_chk, self._advanced_apply_btn):
            widget.setEnabled(enabled)
        self._engine_combo.setEnabled(False)  # Phase 3
        self._kill_switch_chk.setEnabled(False)  # Phase 3
        if not enabled:
            # Only a 404 (old daemon) gets the update notice; a
            # stopped service or transient error must not.
            self._settings_note.setText(
                "Update BondLink to edit settings."
                if (self._config_404 and self._state is not None) else "")

    # -- link editing -------------------------------------------------------

    @safe_slot
    def _on_link_enabled(self, name, checked):
        if name not in self._link_model:
            return
        if not checked:
            enabled_count = sum(1 for m in self._link_model.values()
                                if m["priority"] != "never")
            if enabled_count <= 1:
                self._action_label.setText("At least one link must stay enabled.")
                # Re-tick this name's row (not the first unticked one).
                chk = self._link_table.cellWidget(list(self._link_model).index(name), 0)
                if isinstance(chk, QCheckBox):
                    chk.blockSignals(True)
                    chk.setChecked(True)
                    chk.blockSignals(False)
                return
            self._prev_priority[name] = self._link_model[name]["priority"]
            self._link_model[name]["priority"] = "never"
        else:
            self._link_model[name]["priority"] = self._prev_priority.get(name, "always")
        self._sync_link_row(name)
        self._apply_links()

    @safe_slot
    def _on_link_priority(self, name, text):
        if text in PRIORITIES and name in self._link_model \
                and self._link_model[name]["priority"] != text:
            self._link_model[name]["priority"] = text
            self._apply_links()

    @safe_slot
    def _on_link_weight(self, name):
        names = list(self._link_model)
        if name not in names:
            return
        spin = self._link_table.cellWidget(names.index(name), 3)
        if isinstance(spin, QSpinBox) and spin.value() != self._link_model[name]["weight"]:
            self._link_model[name]["weight"] = spin.value()
            self._apply_links()

    def _sync_link_row(self, name):
        names = list(self._link_model)
        if name not in names:
            return
        row = names.index(name)
        enabled = self._link_model[name]["priority"] != "never"
        chk = self._link_table.cellWidget(row, 0)
        if isinstance(chk, QCheckBox):
            chk.blockSignals(True)
            chk.setChecked(enabled)
            chk.blockSignals(False)
        combo = self._link_table.cellWidget(row, 2)
        if isinstance(combo, QComboBox):
            combo.blockSignals(True)
            combo.setCurrentText(self._link_model[name]["priority"] if enabled
                                 else self._prev_priority.get(name, "always"))
            combo.setEnabled(enabled)
            combo.blockSignals(False)
        spin = self._link_table.cellWidget(row, 3)
        if isinstance(spin, QSpinBox):
            spin.setEnabled(enabled)

    def _apply_links(self):
        links = [{"name": name, "priority": m["priority"], "weight": m["weight"]}
                 for name, m in self._link_model.items()]
        self._run_patch({"links": links})

    # -- DNS / advanced ------------------------------------------------------

    @safe_slot
    def _on_dns_apply(self):
        values = [v.strip() for v in self._dns_edit.text().split(",") if v.strip()]
        if not values:
            self._action_label.setText("Enter at least one DNS server.")
            return
        self._clear_action_feedback()
        self._run_patch({"dns": values})

    @safe_slot
    def _on_advanced_apply(self):
        if not isinstance(self._config, dict):
            return
        current = self._config.get("config", {})
        patch = {}
        if self._engine_combo.currentText() != current.get("engine"):
            patch["engine"] = self._engine_combo.currentText()
        if self._mtu_spin.value() != current.get("tunnelMTU"):
            patch["tunnelMTU"] = self._mtu_spin.value()
        if self._kill_switch_chk.isChecked() != bool(current.get("killSwitch")):
            patch["killSwitch"] = self._kill_switch_chk.isChecked()
        if not patch:
            return
        self._clear_action_feedback()
        self._run_patch(patch)

    def _run_patch(self, patch):
        if self._job is not None and not self._closing:
            # Merge into the one pending patch instead of dropping
            # an edit behind a single _pending slot.
            self._pending_patch.update(patch)
            return
        self._patch_outstanding = True
        self._patch_fields = set(patch)
        self._run(lambda: self.client.patch_config(patch), on_done=self._on_patch_done)

    def _on_patch_done(self, result):
        self._patch_outstanding = False
        patched = set(self._patch_fields)
        if "dns" in patched:
            self._dns_dirty = False
        if patched & {"engine", "tunnelMTU", "killSwitch"}:
            self._advanced_dirty = False
        self._patch_fields = set()
        self._clear_action_feedback()
        restart = result.get("restartRequired") or []
        # Prompt only when the just-patched fields themselves need a
        # restart; already-pending fields stay in the notice, so a
        # declined restart does not re-ask on every later edit.
        if restart and (set(restart) & patched):
            if QMessageBox.question(
                    self, "Restart BondLink?",
                    "These settings need a BondLink restart to take effect:\n"
                    + ", ".join(restart)
                    + "\n\nRestarting drops all current connections. Restart now?",
                    QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
                    QMessageBox.StandardButton.No) == QMessageBox.StandardButton.Yes:
                self._restart_service()
        else:
            self._poll()

    @safe_slot
    def _on_restart_now(self):
        self._clear_action_feedback()
        self._restart_service()

    def _probe_running(self):
        return self._probe_handle is not None and self._probe_handle.running

    @safe_slot
    def _on_probe(self):
        """Probe each link's speed. Downloads about 200 MB per link
        at 170 Mbps combined (up to about 730 MB on faster links),
        so confirm first and refuse while a download is running.
        Runs on its own thread so status polling and control
        actions keep working during the ~40 s probe."""
        if self._probe_running():
            return
        if self._is_downloading():
            self._action_label.setText(
                "Probe blocked: a download is running. Stop it first.")
            return
        if QMessageBox.question(
                self, "Probe links?",
                "Speed probing downloads about 200 MB per link at "
                "170 Mbps combined, up to about 730 MB on faster "
                "links (counts against mobile data), and slows "
                "normal traffic.\n\nContinue?",
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
                QMessageBox.StandardButton.No) != QMessageBox.StandardButton.Yes:
            return
        self._probe_cancel_reason = None
        try:
            self._probe_handle = bondlink.start_probe()
        except bondlink.ProbeError as exc:
            self._action_label.setText(str(exc))
            return
        self._probe_btn.setEnabled(False)
        self._probe_cancel_btn.setVisible(True)
        self._action_label.setText("Probing…")
        threading.Thread(target=self._probe_worker, daemon=True).start()

    def _probe_worker(self):
        try:
            result = self._probe_handle.wait()
        except Exception as exc:  # noqa: BLE001 - reported on the UI thread
            self._probe_signals.failed.emit(exc)
        else:
            self._probe_signals.done.emit(result)

    @safe_slot
    def _on_probe_done(self, result):
        self._probe_handle = None
        self._probe_btn.setEnabled(True)
        self._probe_cancel_btn.setVisible(False)
        self._probe_results = result
        lines = []
        has_suggestion = False
        for link in result.get("links", []):
            weight = link.get("suggestedWeight")
            if isinstance(weight, int) and weight >= 1:
                has_suggestion = True
                lines.append(
                    f"{link.get('name')}: single {link.get('singleMbps', 0):.1f} Mbps, "
                    f"parallel {link.get('parallelMbps', 0):.1f} Mbps "
                    f"-> suggested weight {weight}")
            else:
                lines.append(f"{link.get('name')}: probe failed")
        self._probe_label.setText("\n".join(lines))
        self._probe_apply_btn.setVisible(has_suggestion)
        self._action_label.setText("Probe complete.")

    @safe_slot
    def _on_probe_failed(self, exc):
        self._probe_handle = None
        self._probe_btn.setEnabled(True)
        self._probe_cancel_btn.setVisible(False)
        if "cancelled" in str(exc).lower():
            self._action_label.setText(
                "Probe stopped because a download started."
                if self._probe_cancel_reason == "download"
                else "Probe cancelled.")
            self._probe_cancel_reason = None
        else:
            self._action_label.setText(f"Probe failed: {exc}")

    @safe_slot
    def _on_probe_cancel(self):
        if self._probe_handle is not None:
            self._probe_cancel_reason = "manual"
            self._probe_handle.terminate()
            self._action_label.setText("Cancelling probe…")

    @safe_slot
    def _on_probe_apply(self):
        if not self._probe_results:
            return
        # PATCH replaces the whole links list, so send every link,
        # substituting only valid suggested weights (>= 1 int).
        suggestions = {}
        for link in self._probe_results.get("links", []):
            weight = link.get("suggestedWeight")
            if isinstance(weight, int) and weight >= 1:
                suggestions[link.get("name")] = weight
        links = []
        for name, entry in self._link_model.items():
            out = {"name": name, "priority": entry["priority"],
                   "weight": suggestions.get(name, entry["weight"])}
            links.append(out)
        if links:
            self._run_patch({"links": links})

    # -- actions -----------------------------------------------------------

    def _clear_action_feedback(self):
        self._action_label.setText("")
        self._uac_btn.setVisible(False)
        self._failed_service_action = None

    @safe_slot
    def _on_connect(self):
        self._clear_action_feedback()
        self._run(self.client.connect, on_done=self._poll)

    @safe_slot
    def _on_disconnect(self):
        self._clear_action_feedback()
        self._run(self.client.disconnect, on_done=self._poll)

    @safe_slot
    def _on_start(self):
        self._clear_action_feedback()
        self._run_service("start", bondlink.start_service)

    @safe_slot
    def _on_stop(self):
        if QMessageBox.question(
                self, "Stop BondLink?",
                "Stopping BondLink drops all tunneled connections. Continue?",
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
                QMessageBox.StandardButton.No) != QMessageBox.StandardButton.Yes:
            return
        self._clear_action_feedback()
        self._run_service("stop", bondlink.stop_service)

    @safe_slot
    def _on_mode_changed(self, mode):
        if mode in MODES:
            self._clear_action_feedback()
            self._run(lambda: self.client.set_mode(mode), on_done=self._poll)

    def _restart_service(self):
        """Stop, wait until the service is really stopped, then start.

        sc stop returns early and bondd's shutdown runs netsh and
        PowerShell, so a fixed sleep races the start. A stop failure
        is reported as a stop failure so the UAC retry repeats it.
        """
        def restart():
            ok, message, code = bondlink.stop_service()
            if not ok:
                return ((ok, message, code), "stop")
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline and \
                    bondlink.service_status() not in ("stopped", "unknown"):
                time.sleep(0.5)
            return (bondlink.start_service(), "start")
        self._run(restart, on_done=self._on_service_done)

    def _run_service(self, action, fn):
        self._run(lambda: (fn(), action), on_done=self._on_service_done)

    def _on_service_done(self, result):
        (ok, message, code), action = result
        if ok:
            self._clear_action_feedback()
            self._poll()
        else:
            self._action_label.setText(message)
            # Error 5 (access denied): offer the elevated retry for the
            # action that actually failed.
            self._failed_service_action = action if code == 5 else None
            self._uac_btn.setVisible(self._failed_service_action is not None)

    @safe_slot
    def _on_uac_retry(self):
        action = self._failed_service_action or "start"
        self._clear_action_feedback()
        if ctypes.windll.shell32.ShellExecuteW(
                None, "runas", "sc.exe", f"{action} BondLink", None, 0) <= 32:
            self._action_label.setText(f"Could not launch the elevated {action}.")
        self._poll()

    def _show(self, text, controls):
        self._status_label.setText(text)
        self._set_controls_enabled(controls)

    def _set_controls_enabled(self, enabled):
        for widget in (self._connect_btn, self._disconnect_btn,
                       self._start_btn, self._stop_btn, self._mode_combo):
            widget.setEnabled(enabled)
