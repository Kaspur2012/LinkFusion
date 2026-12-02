"""
LinkFusion Main Window

PyQt6-based graphical interface for the LinkFusion application.
Shows live interface monitoring, download management, and load balancing controls.
"""

import sys
import os
import subprocess
import time
import functools
import inspect
import logging
import logging.handlers
import threading
import traceback
from typing import Dict, List, Optional
from urllib.parse import urlparse, unquote

from PyQt6.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QTabWidget, QTableWidget, QTableWidgetItem, QHeaderView,
    QPushButton, QLabel, QLineEdit, QFileDialog, QProgressBar,
    QGroupBox, QFormLayout, QComboBox, QCheckBox, QMessageBox,
    QSpinBox,
)
from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtGui import QFont, QColor, QPainter, QPainterPath

from linkfusion.models import LinkStatus, LinkState, DownloadTask, DownloadChunk
from linkfusion.health import HealthMonitor
from linkfusion.downloader import (
    ParallelDownloader, DEFAULT_SEGMENT_SIZE,
    LINK_DOWNLOADING, LINK_IDLE, LINK_PARKED, LINK_DONE, LINK_STOPPED,
)
from linkfusion.balancer import LoadBalancer, SOCKS5Proxy
from linkfusion import session

logger = logging.getLogger(__name__)

# Statuses the downloader reports when a task is over, good or bad. Anything
# else means somebody is still working, and the queue must not move on.
TERMINAL_TASK_STATUSES = ("complete", "failed", "cancelled")

# How long a link may move no bytes at all and still be called active. Bytes
# are credited every 1 MB, so this only has to outlast the gap between two
# credits — 5 s covers a link crawling below ~200 KB/s, and is far shorter than
# a dead socket going unnoticed for the length of a segment.
LINK_STALL_SECONDS = 5.0

# A shut-down asked for at the end of a queue waits a minute before it happens,
# so the same command that ends an unattended night can still be called off
# with "shutdown /a" by somebody who came back to the PC.
SHUTDOWN_GRACE_SECONDS = 60


def run_shutdown(*args: str) -> None:
    """Run Windows' shutdown command without a console window flashing.

    The shipped build is windowed; a console child spawned from it would pop up
    a black window on a machine that is, by then, usually being left alone.
    """
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    subprocess.Popen(["shutdown", *args], creationflags=flags)


LOG_FILENAME = "linkfusion.log"
LOG_MAX_BYTES = 1 * 1024 * 1024
LOG_BACKUPS = 3


def log_file_path() -> str:
    """Where the GUI writes its diagnostics.

    The shipped build is windowed (console=False): there is no stderr, so
    without a file every diagnostic the engine produces — including the ones
    that explain a failure — is thrown away.

    The same folder holds the saved queue and settings; named once, in
    linkfusion.session.
    """
    return os.path.join(session.app_data_dir(), LOG_FILENAME)


def install_file_logging() -> str:
    """Mirror the log into a rotating file. Returns the path used."""
    path = log_file_path()
    root = logging.getLogger()
    if any(isinstance(h, logging.handlers.RotatingFileHandler) for h in root.handlers):
        return path
    try:
        handler = logging.handlers.RotatingFileHandler(
            path, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUPS, encoding="utf-8")
    except OSError as e:
        logger.warning(f"Could not open log file {path}: {e}")
        return path
    handler.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)s] %(name)s: %(message)s"))
    if not root.handlers:
        root.setLevel(logging.INFO)
    root.addHandler(handler)
    return path


_error_notice_shown = False


def report_internal_error() -> None:
    """Let the user know once per run that something broke, without a dialog storm."""
    global _error_notice_shown
    if _error_notice_shown:
        return
    _error_notice_shown = True
    app = QApplication.instance()
    if app is None:
        return
    for widget in app.topLevelWidgets():
        notify_user = getattr(widget, "report_internal_error", None)
        if callable(notify_user):
            try:
                notify_user()
            except Exception:
                logger.debug("Could not surface the error in the status bar",
                             exc_info=True)
            return


def _thread_excepthook(args) -> None:
    """Engine threads must never die quietly in a windowed build."""
    logger.error("Unhandled error in thread %s:\n%s",
                 getattr(args.thread, "name", "?"),
                 "".join(traceback.format_exception(
                     args.exc_type, args.exc_value, args.exc_traceback)))


def safe_slot(func):
    """Run a Qt-invoked callback without letting an exception end the process.

    PyQt does not let an application recover from an exception raised by a
    Python slot: it prints the traceback and hands the error to qFatal(), which
    terminates the process on the spot (0xC0000409). Nothing above that can
    catch it — not a QApplication.notify() override, not sys.excepthook, not a
    try around app.exec() (verified against PyQt6 6.11: a raising slot aborts
    the interpreter with and without a notify() override, whether the signal
    comes from a click, a delivered mouse event or a QTimer). In a windowed
    build that looks like the window vanishing mid-download, with no message.

    So the guard has to sit on the Python side of the boundary, on every method
    Qt calls back into. A user should never lose a download in progress because
    a label was set with the wrong type.
    """
    label = getattr(func, "__qualname__", repr(func))

    # PyQt matches a slot to its signal by looking at the callable's signature,
    # and a (*args, **kwargs) wrapper has no useful one: it hands the slot every
    # argument the signal carries. 'clicked' emits a checked flag alongside the
    # click, so a handler written as def f(self) would be called f(self, False)
    # and die on TypeError - which the guard below then swallows, leaving the
    # button looking dead. Work out the real arity once, at import time, and
    # trim to it.
    try:
        _params = list(inspect.signature(func).parameters.values())
    except (TypeError, ValueError):          # builtins, C functions
        _params = None
    _variadic = _params is None or any(p.kind is p.VAR_POSITIONAL for p in _params)
    _max_positional = None if _variadic else len(_params)

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            if _max_positional is not None and len(args) > _max_positional:
                args = args[:_max_positional]
            return func(*args, **kwargs)
        except Exception:
            logger.error(f"Unhandled error in {label}:\n{traceback.format_exc()}")
            report_internal_error()
            return None

    wrapper.__safe_slot__ = True
    return wrapper


class ThroughputGraph(QWidget):
    """Simple throughput graph widget."""
    
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setMinimumHeight(120)
        self.setMaximumHeight(200)
        self.data_points: List[float] = []
        self.max_points = 100
        self.max_value = 1.0  # MB/s, auto-scaled to the visible window
        self.label = "Throughput (MB/s)"
        self.color = QColor(76, 175, 80)  # Green
    
    def add_point(self, value: float):
        self.data_points.append(value)
        if len(self.data_points) > self.max_points:
            self.data_points = self.data_points[-self.max_points:]
        # Scale to the window being shown: a single early spike must not
        # flatten every sample after it onto the baseline.
        peak = max(self.data_points, default=0.0)
        self.max_value = max(peak * 1.2, 1.0)
        self.update()
    
    def clear(self):
        self.data_points = []
        self.max_value = 1.0
        self.update()
    
    @safe_slot
    def paintEvent(self, event):
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        
        width = self.width()
        height = self.height()
        margin = 20
        
        # Draw label
        painter.setFont(QFont("Segoe UI", 8))
        painter.setPen(QColor(150, 150, 150))
        painter.drawText(5, 15, self.label)
        
        if not self.data_points:
            painter.setPen(QColor(100, 100, 100))
            painter.drawText(width // 2 - 30, height // 2, "No data")
            return
        
        # Draw grid
        painter.setPen(QColor(50, 50, 50))
        for i in range(5):
            y = margin + (height - 2 * margin) * i // 4
            painter.drawLine(margin, y, width - 10, y)
            
            # Y-axis labels
            value = self.max_value * (4 - i) / 4
            painter.drawText(2, y - 2, f"{value:.1f}")
        
        # Draw line
        if len(self.data_points) > 1:
            step = (width - margin - 10) / (self.max_points - 1)
            
            # Build path
            path = QPainterPath()
            path.moveTo(margin, height - margin)
            
            for i, value in enumerate(self.data_points):
                x = margin + i * step
                y = height - margin - (value / self.max_value) * (height - 2 * margin)
                path.lineTo(x, y)
            
            path.lineTo(margin + (len(self.data_points) - 1) * step, height - margin)
            path.closeSubpath()
            
            # Fill area under curve
            painter.setBrush(self.color.lighter(150).darker(150))
            painter.setPen(Qt.PenStyle.NoPen)
            painter.drawPath(path)
            
            # Draw line on top
            painter.setPen(self.color)
            painter.setBrush(Qt.BrushStyle.NoBrush)
            painter.drawPath(path)
            
            # Draw current value
            last_value = self.data_points[-1]
            painter.setPen(QColor(255, 255, 255))
            last_x = margin + (len(self.data_points) - 1) * step
            last_y = height - margin - (last_value / self.max_value) * (height - 2 * margin)
            painter.drawText(int(last_x + 5), int(last_y), f"{last_value:.2f}")


def connection_removal_block(links: Dict[str, LinkStatus], name: str) -> str:
    """Why ``name`` has to keep carrying downloads, or "" when it can be let go.

    Called just before a release, while the link is still included. A download
    that starts with nothing to bind to fails outright, and a link that is
    ticked but not answering is no better than an unticked one — so what may
    not be given up is the last connection actually carrying traffic.
    """
    remaining = [link for link in links.values()
                 if not link.user_disabled and link.name != name]
    if not remaining:
        return f"{name} is the only connection in use"
    if not any(link.is_usable for link in remaining):
        return "the only other ticked connection is not answering right now"
    return ""


class InterfaceMonitorWidget(QWidget):
    """Widget that displays live interface monitoring."""
    
    _links_updated = pyqtSignal(dict)  # Fix #9: cross-thread signal
    
    def __init__(self, health_monitor: HealthMonitor, is_downloading=None, parent=None):
        super().__init__(parent)
        self.health_monitor = health_monitor
        # Asked before a connection is released. Unticking the last connection a
        # running download depends on fails that download, and this tab is not
        # where that consequence would be noticed.
        self._is_downloading = is_downloading or (lambda: False)
        self._setup_ui()
        self._connect_signals()
    
    def _setup_ui(self):
        layout = QVBoxLayout(self)
        
        # Header
        header = QHBoxLayout()
        header.addWidget(QLabel("📡 Network Interfaces"))
        header.addStretch()
        
        refresh_btn = QPushButton("Refresh")
        refresh_btn.clicked.connect(self.health_monitor.discover_and_init)
        header.addWidget(refresh_btn)
        layout.addLayout(header)
        
        # Interface table
        self.table = QTableWidget()
        self.table.setColumnCount(8)
        self.table.setHorizontalHeaderLabels([
            "Name", "IP Address", "State", "Latency", 
            "Loss %", "Throughput", "Weight", "Include"
        ])
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        layout.addWidget(self.table)
        
        # Status bar
        status_layout = QHBoxLayout()
        self.status_label = QLabel("Monitoring...")
        status_layout.addWidget(self.status_label)
        status_layout.addStretch()
        layout.addLayout(status_layout)
    
    def _connect_signals(self):
        # Fix #9: bridge background thread -> GUI thread via signal
        self.health_monitor.on_update(lambda links: self._links_updated.emit(dict(links)))
        self._links_updated.connect(self._update_table)
    
    @safe_slot
    def _on_include_toggle(self, link_name: str, state: int):
        """Toggle user_disabled flag on a link."""
        disabled = (state == 0)  # Qt.Unchecked = disabled
        if disabled and self._is_downloading():
            block = connection_removal_block(
                self.health_monitor.get_links(), link_name)
            if block:
                self.status_label.setText(
                    f"Cannot release {link_name} while a download is running "
                    f"— {block}")
                self._retick(link_name, True)
                return
        self.health_monitor.set_link_disabled(link_name, disabled)
        # Update the status label
        links = self.health_monitor.get_links()
        usable = sum(1 for l in links.values() if l.is_usable)
        self.status_label.setText(f"{usable}/{len(links)} interfaces usable for bonding")

    def _retick(self, link_name: str, checked: bool):
        """Put a row's checkbox back where the monitor says it belongs."""
        for row in range(self.table.rowCount()):
            item = self.table.item(row, 0)
            if item is None or item.text() != link_name:
                continue
            box = self.table.cellWidget(row, 7)
            if isinstance(box, QCheckBox):
                box.blockSignals(True)
                box.setChecked(checked)
                box.blockSignals(False)
            return
    
    @safe_slot
    def _update_table(self, links: Dict[str, LinkStatus]):
        """Refresh every row, and drop rows for interfaces that have gone away."""
        seen = set()
        row = 0
        while row < self.table.rowCount():
            name_item = self.table.item(row, 0)
            name = name_item.text() if name_item is not None else ""
            if name not in links:
                # Adapter disabled, dongle pulled, VPN torn down: the row used
                # to sit there forever and kept its last known stats.
                self.table.removeRow(row)
                continue
            self._update_row(row, links[name])
            seen.add(name)
            row += 1

        # Add new interfaces
        for name, link in links.items():
            if name not in seen:
                row = self.table.rowCount()
                self.table.insertRow(row)
                self._update_row(row, link)

        # Update status
        usable = sum(1 for l in links.values() if l.is_usable)
        self.status_label.setText(f"{usable}/{len(links)} interfaces usable for bonding")
    
    def _update_row(self, row: int, link: LinkStatus):
        # Name
        self.table.setItem(row, 0, QTableWidgetItem(link.name))
        
        # IP
        self.table.setItem(row, 1, QTableWidgetItem(link.ip_address))
        
        # State
        state_item = QTableWidgetItem(link.state.value.upper())
        if link.state == LinkState.UP:
            state_item.setForeground(QColor(76, 175, 80))
        elif link.state == LinkState.DOWN:
            state_item.setForeground(QColor(244, 67, 54))
        else:
            state_item.setForeground(QColor(255, 152, 0))
        self.table.setItem(row, 2, state_item)
        
        # Latency
        latency_str = f"{link.avg_latency:.1f}ms" if link.avg_latency != float('inf') else "N/A"
        self.table.setItem(row, 3, QTableWidgetItem(latency_str))
        
        # Loss
        loss_str = f"{link.packet_loss:.1f}%"
        loss_item = QTableWidgetItem(loss_str)
        if link.packet_loss > 50:
            loss_item.setForeground(QColor(244, 67, 54))
        elif link.packet_loss > 10:
            loss_item.setForeground(QColor(255, 152, 0))
        self.table.setItem(row, 4, loss_item)
        
        # Throughput
        self.table.setItem(row, 5, QTableWidgetItem(link._format_throughput(link.est_throughput)))
        
        # Weight
        self.table.setItem(row, 6, QTableWidgetItem(f"{link.weight:.2f}"))
        
        # Include checkbox — rebuilt only when this row is a different
        # interface, so a row shifting up after a removal cannot inherit the
        # previous owner's checkbox (and its captured link name).
        checkbox = self.table.cellWidget(row, 7)
        if (not isinstance(checkbox, QCheckBox)
                or checkbox.property("link_name") != link.name):
            checkbox = QCheckBox()
            checkbox.setProperty("link_name", link.name)
            checkbox.setToolTip(f"Let downloads use {link.name}. "
                                f"Untick to keep it free for other apps.")
            checkbox.stateChanged.connect(
                lambda state, ln=link.name: self._on_include_toggle(ln, state)
            )
            self.table.setCellWidget(row, 7, checkbox)
        # Reflect what the monitor says without echoing a change back to it
        checkbox.blockSignals(True)
        checkbox.setChecked(not link.user_disabled)
        checkbox.blockSignals(False)


def _as_int(value) -> int:
    """A saved number, or zero when the file held something else."""
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


class QueueItem:
    """One entry in the download queue. Plain Python object; shared between
    the queue worker thread and the GUI (Qt widgets are only touched on the
    GUI thread via signals)."""

    QUEUED = "Queued"
    DOWNLOADING = "Downloading"
    PAUSED = "Paused"
    FINISHED = "Finished"
    FAILED = "Failed"
    CANCELLED = "Cancelled"

    def __init__(self, url: str, save_path: str):
        self.url = url
        self.save_path = save_path
        self.display_name = os.path.basename(save_path) or save_path
        self.status = self.QUEUED
        self.total_size = 0
        self.downloaded = 0
        self.error = ""

    def to_dict(self) -> Dict:
        return {
            "url": self.url,
            "save_path": self.save_path,
            "display_name": self.display_name,
            "status": self.status,
            "total_size": self.total_size,
            "downloaded": self.downloaded,
            "error": self.error,
        }

    @classmethod
    def from_dict(cls, data: Dict, record=None) -> "QueueItem":
        """Rebuild an item from the saved queue, deciding what it looks like now.

        Nothing comes back as it was left. A download that was running is not
        running any more, and one that was cancelled with "keep for later" was
        kept for exactly this moment. So the status is derived from what the
        disk holds rather than repeated from what the list remembered:

            finished and the file is there  ->  stays finished
            progress on disk                ->  paused, waiting for Start
            nothing to continue from        ->  queued, from the beginning

        Whether those bytes may actually be reused is the engine's decision at
        Start (see linkfusion.session); this only decides what the row says
        until then, so that opening the program shows the downloads the user
        was talking about instead of an empty list.
        """
        item = cls(str(data.get("url") or ""), str(data.get("save_path") or ""))
        if data.get("display_name"):
            item.display_name = str(data["display_name"])
        item.total_size = _as_int(data.get("total_size"))
        item.downloaded = _as_int(data.get("downloaded"))

        if str(data.get("status") or "") == cls.FINISHED:
            if os.path.exists(item.save_path):
                item.status = cls.FINISHED
                return item
            # The finished file has been deleted since: offer the download
            # again instead of keeping a row that can never mean anything.
            item.status = cls.QUEUED
            item.downloaded = 0
            return item

        if record is not None and record.completed_bytes:
            # The record beside the file is nearer the truth than the list was
            item.downloaded = record.completed_bytes
            if record.total_size:
                item.total_size = record.total_size
            item.status = cls.PAUSED
        elif item.downloaded > 0:
            item.status = cls.PAUSED
        else:
            item.status = cls.QUEUED
            item.downloaded = 0
        item.error = ""      # whatever went wrong was in the previous session
        return item

    def progress_text(self) -> str:
        if self.status == self.QUEUED:
            return "\u2014"
        if self.status == self.FINISHED:
            return f"{self.total_size / (1024 * 1024):.1f} MB" if self.total_size else "\u2014"
        if self.status == self.CANCELLED:
            return "cancelled"
        pct = (self.downloaded / self.total_size * 100) if self.total_size else 0
        if self.status == self.FAILED:
            return f"{pct:.0f}%"
        return (f"{pct:.0f}% "
                f"({self.downloaded / (1024 * 1024):.1f}/"
                f"{self.total_size / (1024 * 1024):.1f} MB)")


class DownloadPanel(QWidget):
    """Panel for managing downloads."""
    
    # Fix #9: cross-thread signals for all downloader callbacks
    _progress_updated = pyqtSignal(object)
    _download_complete = pyqtSignal(object)
    _download_error = pyqtSignal(object, str)
    _chunk_complete = pyqtSignal(object)
    # Queue worker thread -> GUI thread
    _queue_rebuild = pyqtSignal()
    _item_status = pyqtSignal(object)
    _item_progress = pyqtSignal(object)
    _item_started = pyqtSignal()
    _queue_finished = pyqtSignal(str)
    # Health monitor thread -> GUI thread
    _links_snapshot = pyqtSignal(object)
    
    def __init__(self, downloader: ParallelDownloader, store=None,
                 health_monitor=None, parent=None):
        super().__init__(parent)
        self.downloader = downloader
        # Where the queue and the settings are remembered. Injectable so a test
        # does not write into the user's real download list.
        self._store = store or session.Store()
        # Which connections a download may bind to. Same source of truth as the
        # Interfaces tab, so the two tabs cannot drift apart.
        self._health_monitor = health_monitor
        # The include box of each connection row, and the connection each row
        # currently stands for. Both are only ever rewritten from the monitor.
        self._link_boxes: Dict[str, QCheckBox] = {}
        self._chunk_rows: List[str] = []
        self.current_task: Optional[DownloadTask] = None
        self.throughput_graph = ThroughputGraph()
        self.throughput_graph.label = "Combined Throughput (MB/s)"
        self._queue_items: List[QueueItem] = []
        # The queue list is read by the queue worker thread and mutated by the
        # GUI (reorder, remove, clear): every access goes through this lock.
        self._queue_lock = threading.Lock()
        self._current_item: Optional[QueueItem] = None
        self._queue_running = False
        self._stop_event = threading.Event()
        self._closing = False            # app is shutting down: no dialogs
        self._generation = 0             # guards against a stale queue worker
        self._cancel_deleted_file = True  # what Cancel did with the partial file
        self._last_error = ""
        # The shut-down box is honoured only by a queue that ran out of work on
        # its own; Clear Queue, a close and a restart all mean somebody is at
        # the PC, which is the opposite situation. Both are per session.
        self._queue_ended_naturally = False
        self._shutdown_pending = False
        self._setup_ui()
        self._connect_signals()
        self._restore_queue()

    # ------------------------------------------------------------- persistence

    def _save_queue(self, force: bool = True):
        """Write the list out so the next start can show it.

        Never raised to the caller: the download in front of the user matters
        more than the list, and Store already logs what went wrong.
        """
        with self._queue_lock:
            payload = [item.to_dict() for item in self._queue_items]
        try:
            self._store.save_queue(payload, force=force)
        except Exception:
            logger.exception("Could not save the download list")

    def _restore_queue(self):
        """Show the downloads this program was told about last time."""
        items: List[QueueItem] = []
        resumable = 0
        for data in self._store.load_queue():
            saved_path = str(data.get("save_path") or "")
            record = None
            if saved_path and str(data.get("status") or "") != QueueItem.FINISHED:
                # What is on disk beside the file outranks what the list
                # remembered: the list is a snapshot of a display.
                record = session.DownloadRecord.load_for(saved_path)
            item = QueueItem.from_dict(data, record)
            if not item.url or not item.save_path:
                continue
            if item.status == QueueItem.PAUSED:
                resumable += 1
            items.append(item)

        if not items:
            return
        with self._queue_lock:
            self._queue_items = items
        self._rebuild_queue_table()
        if resumable:
            self._show_status(
                f"{resumable} download(s) from the last session are paused — "
                f"press Start to continue them", msecs=15000)
    
    def _setup_ui(self):
        layout = QVBoxLayout(self)
        
        # URL input
        url_layout = QHBoxLayout()
        self.url_input = QLineEdit()
        self.url_input.setPlaceholderText("https://example.com/file.zip")
        url_layout.addWidget(self.url_input, 1)
        
        self.add_btn = QPushButton("Add to queue")
        self.add_btn.clicked.connect(self._add_to_queue)
        self.add_btn.setMinimumWidth(110)
        url_layout.addWidget(self.add_btn)
        
        layout.addLayout(url_layout)
        
        # Output path
        path_layout = QHBoxLayout()
        path_layout.addWidget(QLabel("Save to:"))
        self.output_path = QLineEdit()
        self.output_path.setPlaceholderText("Select output path...")
        path_layout.addWidget(self.output_path, 1)
        
        browse_btn = QPushButton("Browse...")
        browse_btn.clicked.connect(self._browse_output)
        path_layout.addWidget(browse_btn)
        
        clear_inputs_btn = QPushButton("Clear")
        clear_inputs_btn.clicked.connect(self._clear_inputs)
        clear_inputs_btn.setToolTip("Clear the URL and Save to fields")
        path_layout.addWidget(clear_inputs_btn)
        
        layout.addLayout(path_layout)
        
        # Queue control buttons
        controls_layout = QHBoxLayout()
        self.start_btn = QPushButton("Start")
        self.start_btn.clicked.connect(self._start_queue)
        self.start_btn.setToolTip("Start processing the download queue (one file at a time, in order)")
        self.start_btn.setMinimumWidth(80)
        controls_layout.addWidget(self.start_btn)
        
        self.pause_btn = QPushButton("Pause")
        self.pause_btn.clicked.connect(self._toggle_pause)
        self.pause_btn.setMinimumWidth(80)
        self.pause_btn.setEnabled(False)
        controls_layout.addWidget(self.pause_btn)
        
        self.cancel_btn = QPushButton("Cancel")
        self.cancel_btn.clicked.connect(self._cancel_download)
        self.cancel_btn.setMinimumWidth(80)
        self.cancel_btn.setEnabled(False)
        controls_layout.addWidget(self.cancel_btn)
        
        self.clear_queue_btn = QPushButton("Clear Queue")
        self.clear_queue_btn.clicked.connect(self._clear_queue)
        self.clear_queue_btn.setToolTip("Stop the current download and remove all queue items")
        self.clear_queue_btn.setMinimumWidth(100)
        controls_layout.addWidget(self.clear_queue_btn)
        
        controls_layout.addStretch()
        layout.addLayout(controls_layout)

        # Unattended runs: the queue is left to finish on its own, and the PC
        # goes down with it. Unticked every launch — a remembered "shut down
        # when done" is the kind of setting that powers a machine off under
        # somebody who has forgotten it is armed.
        self.shutdown_check = QCheckBox(
            "Shut down the PC when all downloads finish")
        self.shutdown_check.setToolTip(
            "For unattended runs: once every item in the queue has finished, "
            "Windows shuts down. It waits a minute first, so 'shutdown /a' can "
            "call it off; a queue you stop yourself never shuts anything down.")
        shutdown_row = QHBoxLayout()
        shutdown_row.addWidget(self.shutdown_check)
        shutdown_row.addStretch()
        layout.addLayout(shutdown_row)
        
        # Throughput graph
        graph_group = QGroupBox("Live Throughput")
        graph_layout = QVBoxLayout()
        graph_layout.addWidget(self.throughput_graph)
        graph_group.setLayout(graph_layout)
        layout.addWidget(graph_group)
        
        # Progress
        progress_layout = QVBoxLayout()
        
        self.progress_bar = QProgressBar()
        self.progress_bar.setValue(0)
        progress_layout.addWidget(self.progress_bar)
        
        # Stats
        stats_layout = QHBoxLayout()
        self.speed_label = QLabel("Speed: --")
        self.eta_label = QLabel("ETA: --")
        self.size_label = QLabel("Size: --")
        self.segments_label = QLabel("Segments: --")
        stats_layout.addWidget(self.speed_label)
        stats_layout.addWidget(self.eta_label)
        stats_layout.addWidget(self.size_label)
        stats_layout.addWidget(self.segments_label)
        progress_layout.addLayout(stats_layout)
        
        layout.addLayout(progress_layout)
        
        # Download queue
        queue_group = QGroupBox("Download Queue")
        queue_layout = QVBoxLayout()
        self.queue_count_label = QLabel("empty")
        self.queue_count_label.setStyleSheet("color: gray;")
        queue_layout.addWidget(self.queue_count_label)
        
        self.queue_table = QTableWidget()
        self.queue_table.setColumnCount(4)
        self.queue_table.setHorizontalHeaderLabels(
            ["File", "Status", "Progress", "Actions"]
        )
        self.queue_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.queue_table.horizontalHeader().setSectionResizeMode(3, QHeaderView.ResizeMode.Fixed)
        self.queue_table.setColumnWidth(3, 100)
        self.queue_table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.queue_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        queue_layout.addWidget(self.queue_table)
        queue_group.setLayout(queue_layout)
        layout.addWidget(queue_group)
        
        # Chunk details. One row per connection, with the switch that keeps it
        # for the downloads or hands it back to the rest of the PC: this table
        # is where a person looks when a download is slow or a video is
        # buffering, so the tick belongs in it, not in a group of its own.
        chunk_group = QGroupBox("Download Chunks")
        chunk_group.setToolTip(
            "Tick a connection to let downloads use it. Untick one to keep it "
            "free for video, calls and everything else on this PC.")
        chunk_layout = QVBoxLayout()
        self.chunk_table = QTableWidget()
        self.chunk_table.setColumnCount(7)
        # Short headings: with the box taking a column of its own, the table has
        # to keep fitting across the window instead of turning into a sideways
        # scroll, which is the last thing a status table should do.
        self.chunk_table.setHorizontalHeaderLabels([
            "Use", "Link", "Segments", "Downloaded", "% of File",
            "Speed", "Status"
        ])
        self.chunk_table.verticalHeader().setVisible(False)
        self.chunk_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.chunk_table.horizontalHeader().setSectionResizeMode(
            0, QHeaderView.ResizeMode.Fixed)
        self.chunk_table.setColumnWidth(0, 44)
        chunk_layout.addWidget(self.chunk_table)
        chunk_group.setLayout(chunk_layout)
        layout.addWidget(chunk_group)
    
    def _connect_signals(self):
        # Fix #9: bridge background threads -> GUI thread via signals
        self.downloader.on_progress(lambda t: self._progress_updated.emit(t))
        self.downloader.on_complete(lambda t: self._download_complete.emit(t))
        self.downloader.on_error(lambda t, e: self._download_error.emit(t, e))
        self.downloader.on_chunk_complete(lambda c: self._chunk_complete.emit(c))
        self.downloader.on_cancelled(lambda t: self._download_complete.emit(t))
        
        self._progress_updated.connect(self._on_progress)
        self._download_complete.connect(self._on_complete)
        self._download_error.connect(self._on_error)
        self._chunk_complete.connect(self._on_chunk_complete)
        
        # Queue worker -> GUI
        self._queue_rebuild.connect(self._rebuild_queue_table)
        self._item_status.connect(self._on_item_status)
        self._item_progress.connect(self._on_item_progress)
        self._item_started.connect(self._on_item_started)
        self._queue_finished.connect(self._on_queue_finished)

        # Unticking the box after the queue has ended is how a shut-down that
        # is already on its way gets called off.
        self.shutdown_check.toggled.connect(self._on_shutdown_toggled)
        
        # The Interfaces tab has the same switches. The health monitor holds the
        # only copy of that state, so this panel draws from it rather than
        # keeping a list of its own that could disagree. It is also what keeps
        # the connection rows there when no download has run yet.
        monitor = self._monitor()
        if monitor is not None:
            self._links_snapshot.connect(self._refresh_link_rows)
            try:
                monitor.on_update(lambda links: self._links_snapshot.emit(dict(links)))
            except Exception:
                logger.exception("Could not subscribe to interface updates")
        self._refresh_link_rows()
    
    def _derive_filename_from_url(self, url: str) -> str:
        """Derive a filename from a URL (same logic as cli.py's cmd_download)."""
        if not url:
            return "download"
        parsed = urlparse(url)
        name = os.path.basename(unquote(parsed.path))
        return name or "download"
    
    @safe_slot
    def _browse_output(self):
        current = self.output_path.text().strip()
        start_dir = os.path.dirname(current) if current else ""
        folder = QFileDialog.getExistingDirectory(self, "Select Download Folder", start_dir)
        if not folder:
            return
        filename = self._derive_filename_from_url(self.url_input.text().strip())
        self.output_path.setText(os.path.join(folder, filename))
    
    @safe_slot
    def _clear_inputs(self):
        """Clear the URL and Save to input fields."""
        self.url_input.clear()
        self.output_path.clear()
    
    @safe_slot
    def _add_to_queue(self):
        """Snapshot the current URL + save path as a new queue item."""
        url = self.url_input.text().strip()
        output = self.output_path.text().strip()
        
        if not url:
            QMessageBox.warning(self, "Error", "Please enter a URL")
            return
        
        if not output:
            QMessageBox.warning(self, "Error", "Please select a save location")
            return

        if self._find_duplicate(url, output) is not None:
            # Two rows for the same file would be two downloads writing one
            # .part. With the queue surviving restarts this is an easy mistake:
            # the row is still there, and typing the URL in again looks safe.
            self._show_status("That file is already in the queue")
            return

        item = QueueItem(url, output)
        with self._queue_lock:
            self._queue_items.append(item)
        self._rebuild_queue_table()
        self._save_queue()

        note = self._partial_note(output)
        if note:
            self._show_status(f"{item.display_name}: {note}", msecs=12000)

    def _find_duplicate(self, url: str, save_path: str) -> Optional[QueueItem]:
        """An unfinished item already queued for this URL and destination."""
        wanted = os.path.normcase(os.path.abspath(save_path))
        with self._queue_lock:
            for item in self._queue_items:
                if item.status == QueueItem.FINISHED:
                    continue
                if item.url != url:
                    continue
                try:
                    other = os.path.normcase(os.path.abspath(item.save_path))
                except (OSError, ValueError):
                    other = item.save_path
                if other == wanted:
                    return item
        return None

    def _partial_note(self, save_path: str) -> str:
        """Say what will happen with the bytes already sitting at that name."""
        record = session.DownloadRecord.load_for(save_path)
        if record is not None and record.completed_bytes:
            return (f"{record.percent:.0f}% of this file is already downloaded; "
                    f"Start will continue from there")
        if os.path.exists(session.part_path_for(save_path)):
            return ("a partial file is here but nothing records which parts of "
                    "it are intact, so it will be downloaded again")
        return ""
    
    def _set_controls(self, active: bool):
        """Enable/disable the queue control buttons."""
        self._queue_running = active
        self.start_btn.setEnabled(not active)
        self.pause_btn.setEnabled(active)
        self.cancel_btn.setEnabled(active)
        # The guard on releasing the last live connection switches on with the
        # queue, so the rows are redrawn to match.
        self._refresh_link_rows()
    
    def _snapshot_items(self) -> List[QueueItem]:
        """A stable copy of the queue, safe to use while the worker runs."""
        with self._queue_lock:
            return list(self._queue_items)

    def _show_status(self, message: str, msecs: int = 8000):
        """Report on the window's status bar (this panel has none of its own)."""
        logger.info(message)
        window = self.window()
        bar = window.statusBar() if hasattr(window, "statusBar") else None
        if bar is not None:
            bar.showMessage(message, msecs)

    # ------------------------------------------------------------- connections

    @property
    def queue_running(self) -> bool:
        """True while the queue worker owns the downloads, paused included."""
        return self._queue_running

    def _refresh_link_rows(self, links=None):
        """Redraw the connection rows now: a monitor cycle, or one click.

        ``links`` is the monitor's snapshot, ignored: the table reads the
        monitor itself so a row cannot be drawn from a copy that is a cycle
        behind. The signal exists only to bring the monitor's thread here.
        """
        self._update_chunk_table(self.current_task)

    def _sync_link_rows(self, names: List[str]):
        """One row and one include box per connection, in name order.

        The boxes are rebuilt only when the set of connections changes: a box
        redrawn under the mouse eats the click, and a table rebuilt on every
        monitor cycle would be one long flicker. Row order is the name order,
        so a rebuild is the only thing that can move a row.
        """
        if names == self._chunk_rows:
            return
        for box in self._link_boxes.values():
            # Out of the view before the rows go: a widget still in a row that
            # is about to be deleted would take the Python wrapper with it.
            box.setParent(None)
            box.deleteLater()
        self._link_boxes = {}
        self.chunk_table.setRowCount(len(names))
        self._chunk_rows = list(names)

    def _link_box(self, row: int, link: Optional[LinkStatus], name: str) -> QCheckBox:
        """The box in front of a connection's name, set to what the monitor says.

        Setting it has its signals blocked: a row being refreshed must not read
        as a tick, or every monitor cycle would write the state back and undo
        whatever the other tab just changed.
        """
        box = self._link_boxes.get(name)
        if box is None:
            box = QCheckBox()
            box.setAccessibleName(f"Use {name} for downloads")
            box.stateChanged.connect(
                lambda state, ln=name: self._on_connection_toggle(ln, state))
            self._link_boxes[name] = box
            self.chunk_table.setCellWidget(row, 0, box)
        if link is not None:
            where = f" ({link.ip_address})" if link.ip_address else ""
            box.setToolTip(f"Let downloads use {name}{where}. "
                           f"Untick to keep it free for other apps.")
            box.blockSignals(True)
            box.setChecked(not link.user_disabled)
            box.blockSignals(False)
        return box

    @safe_slot
    def _on_connection_toggle(self, link_name: str, state: int):
        """Hand one connection to the downloads, or back to the rest of the PC."""
        monitor = self._monitor()
        if monitor is None:
            return

        include = bool(state)
        try:
            links = monitor.get_links()
        except Exception:
            logger.exception("Could not read the interface list")
            links = {}

        if not include and self._queue_running:
            block = connection_removal_block(links, link_name)
            if block:
                self._show_status(f"Cannot release {link_name} while a download "
                                  f"is running — {block}", msecs=10000)
                # The monitor still says the connection is included, and the row
                # is drawn from that, so this is the tick going back on.
                self._refresh_link_rows()
                return

        monitor.set_link_disabled(link_name, not include)
        # The row says "free" now rather than whenever the monitor next reports:
        # the click and the confirmation should not be a couple of seconds apart.
        self._refresh_link_rows()

    def _monitor(self):
        """The health monitor behind the connection switches, if there is one.

        MainWindow hands this panel the same monitor it handed the downloader,
        so reading one and writing the other would only work by accident: the
        rows would be drawn from one object and the click sent to another.
        """
        return self._health_monitor or getattr(self.downloader, 'health_monitor', None)

    def _no_connection_checked(self) -> bool:
        """True when every interface found has been unticked by hand.

        Only the hand-written part counts here: with nothing ticked the engine
        fails a task the moment it starts, which reads like a broken program.
        """
        monitor = self._monitor()
        if monitor is None:
            return False
        try:
            links = list(monitor.get_links().values())
        except Exception:
            logger.exception("Could not read the interface list")
            return False
        return bool(links) and all(link.user_disabled for link in links)

    @safe_slot
    def _start_queue(self):
        """Start processing the queue (one file at a time, in order)."""
        if self._queue_running:
            return
        
        if self._no_connection_checked():
            # The engine would fail the task with "no usable network
            # interfaces", which reads like a broken program rather than a
            # setting that was left switched off.
            self._show_status("Every connection is unticked in the Download "
                              "Chunks list — tick at least one to start",
                              msecs=10000)
            return
        
        # Convenience: nothing queued but a full input -> add it first
        if not self._queue_items:
            url = self.url_input.text().strip()
            output = self.output_path.text().strip()
            if url and output:
                with self._queue_lock:
                    self._queue_items.append(QueueItem(url, output))
                self._rebuild_queue_table()
                self._save_queue()

        # An item that came back from the last session is paused, not queued:
        # it was not running when the program closed, and Start is what turns
        # "remembered" into "downloading". The button is disabled while a queue
        # is running, so a paused item reachable from here is always one that
        # is waiting for this click and nothing else.
        with self._queue_lock:
            waiting = [i for i in self._queue_items
                       if i.status == QueueItem.PAUSED]
            for item in waiting:
                item.status = QueueItem.QUEUED
        if waiting:
            self._rebuild_queue_table()
            self._save_queue()

        if not any(i.status == QueueItem.QUEUED for i in self._snapshot_items()):
            QMessageBox.information(
                self, "Queue",
                "No queued items to start.\nEnter a URL and click 'Add to queue' first."
            )
            return
        
        self._stop_event.clear()
        with self._queue_lock:
            # A run that is still winding down (Clear Queue then Start again,
            # for instance) must not report its result onto the new run.
            self._generation += 1
            gen = self._generation
        self._cancel_deleted_file = True
        self._set_controls(True)
        t = threading.Thread(target=self._queue_worker, name="queue-worker",
                             daemon=True, args=(gen,))
        t.start()
    
    def _queue_worker(self, generation: int):
        """Background thread: process queued items one at a time, in order."""
        try:
            while (not self._stop_event.is_set()
                   and self._generation == generation):
                with self._queue_lock:
                    item = next(
                        (i for i in self._queue_items if i.status == QueueItem.QUEUED),
                        None
                    )
                    if item is not None:
                        # Claimed here, under the lock: a remove or a reorder
                        # on the GUI thread cannot slip in between picking the
                        # item and marking it as started.
                        item.status = QueueItem.DOWNLOADING
                        item.error = ""
                if item is None:
                    break

                self._current_item = item
                self._last_error = ""
                self._item_started.emit()
                self._queue_rebuild.emit()

                try:
                    task = self.downloader.create_task(item.url, item.save_path)
                    self.current_task = task
                    self.downloader.run(task)
                except Exception as e:
                    # Nothing an item can do is allowed to kill this thread:
                    # if it did, the queue would sit there with the item
                    # spinning and Start disabled for the rest of the session.
                    logger.exception(f"Could not start download: {item.url}")
                    item.status = QueueItem.FAILED
                    item.error = str(e) or e.__class__.__name__
                    self._queue_rebuild.emit()
                    continue

                # Wait for terminal state
                while (not self._stop_event.is_set()
                       and self._generation == generation
                       and task.status not in TERMINAL_TASK_STATUSES):
                    time.sleep(0.2)
                
                if self._stop_event.is_set() or self._generation != generation:
                    break  # forced stop (Clear Queue / app close / restarted)
                
                with self._queue_lock:
                    item.total_size = task.total_size
                    item.downloaded = task.total_downloaded
                    if task.status == "complete":
                        item.status = QueueItem.FINISHED
                    elif task.status == "cancelled":
                        item.status = QueueItem.CANCELLED
                    else:
                        item.status = QueueItem.FAILED
                        if not item.error:
                            item.error = self._last_error or "Download failed"

                self._queue_rebuild.emit()
                self._item_progress.emit(item)
        except Exception:
            logger.exception("Queue worker crashed")
        finally:
            # Queue exhausted or forced stop: re-enable the controls. This is
            # in a finally so a crash cannot leave the panel stuck on
            # 'Downloading' with Start and Cancel dead.
            if self._generation != generation:
                logger.info("Queue worker superseded by a newer run; staying quiet")
            else:
                items = self._snapshot_items()
                finished = sum(1 for i in items if i.status == QueueItem.FINISHED)
                # Read before the emit, on this side of the signal: by the time
                # the GUI thread handles it, a new run may have cleared the
                # event, and a stop nobody asked for must not look natural.
                self._queue_ended_naturally = not self._stop_event.is_set()
                self._queue_finished.emit(
                    f"Queue finished: {finished}/{len(items)} completed")
    
    @safe_slot
    def _toggle_pause(self):
        """Toggle between pause and resume for the current download."""
        if not self.current_task:
            return
        
        item = self._current_item
        if self.current_task.status == "paused":
            if not self.downloader.resume(self.current_task):
                # Stopped by another route (Cancel, Clear) since we drew the
                # button: don't pretend the download is running again.
                logger.info("Resume refused: download is no longer active")
                self.pause_btn.setText("Pause")
                self._show_status("Nothing to resume — that download has ended")
                return
            self.pause_btn.setText("Pause")   # next click pauses again
            if item:
                item.status = QueueItem.DOWNLOADING
        else:
            if not self.downloader.pause(self.current_task):
                logger.info("Pause refused: download is not active")
                self.pause_btn.setText("Pause")
                self._show_status("Nothing to pause — that download has ended")
                return
            self.pause_btn.setText("Resume")  # next click resumes
            if item:
                item.status = QueueItem.PAUSED
        
        if item:
            self._item_status.emit(item)
    
    @safe_slot
    def _cancel_download(self):
        """Cancel the current download only; the rest of the queue continues."""
        if not self.current_task:
            return
        if self.current_task.status in TERMINAL_TASK_STATUSES:
            self._show_status("That download has already ended")
            return

        delete = self._ask_cancel_keeps_file()
        if delete is None:
            return          # "No": nothing was cancelled, keep downloading
        self._cancel_deleted_file = delete
        self.downloader.cancel(self.current_task, delete_file=delete)
        # The queue worker detects the cancelled state and moves on
        if delete:
            self._show_status("Cancelled — the partial file was deleted")
        else:
            self._show_status("Cancelled — what was downloaded so far is kept; "
                              "Start will continue it", msecs=12000)
        self._save_queue()

    def _ask_cancel_keeps_file(self, question: str = "Cancel this download?") -> Optional[bool]:
        """True to delete the partial file, False to keep it, None to back out.

        Deleting used to be the only thing Cancel could do, which made it the
        most expensive button in the program: stopping a 40 GB download to
        change where it was going cost every byte of it. Keeping is the
        default now, because with a saved queue and a progress record the bytes
        are worth something again.
        """
        if self._closing:
            return False        # shutting down: nobody is there to answer
        box = QMessageBox(self)
        box.setWindowTitle("Cancel Download")
        box.setText(question)
        box.setInformativeText(
            "Keep the data downloaded so far so it can be continued later, or "
            "delete it now.\n\nThe rest of the queue will continue either way.")
        keep = box.addButton("Keep for later", QMessageBox.ButtonRole.AcceptRole)
        remove = box.addButton("Delete now", QMessageBox.ButtonRole.DestructiveRole)
        box.addButton(QMessageBox.StandardButton.No)
        box.setDefaultButton(keep)
        box.exec()
        clicked = box.clickedButton()
        if clicked is remove:
            return True
        if clicked is keep:
            return False
        return None
    
    @safe_slot
    def _clear_queue(self):
        """Full reset: stop the current download and remove all queue items."""
        self._stop_event.set()
        with self._queue_lock:
            self._queue_items = []
            self._current_item = None
        task = self.current_task
        if task is not None and task.status not in TERMINAL_TASK_STATUSES:
            self._cancel_deleted_file = True
            self.downloader.cancel(task, delete_file=True)
        self._set_controls(False)
        self.pause_btn.setText("Pause")
        self._rebuild_queue_table()
        # Clear Queue means "forget this list", so the saved copy goes too —
        # otherwise the downloads would reappear next time the program opens,
        # which is the opposite of what the button says. The half-downloaded
        # files themselves are left alone.
        self._store.discard()
    
    def _shutdown(self):
        """Stop the queue and current download quietly (app close)."""
        # Close first: a modal dialog opened from a callback while the window
        # is being torn down would block the exit on a button nobody can see.
        self._closing = True
        self._stop_event.set()
        task = self.current_task
        item = self._current_item
        if task is not None and task.status not in TERMINAL_TASK_STATUSES:
            # Keep what was downloaded: the .part sidecar stays on disk (the
            # destination name was never created, so nothing is faked), and
            # cancel() writes down which ranges of it are intact.
            self._cancel_deleted_file = False
            self.downloader.cancel(task, delete_file=False)
            if item is not None:
                # Saying "Downloading" about a program that is about to not be
                # running anything would be a claim the next start could not
                # take back on its own.
                with self._queue_lock:
                    item.downloaded = max(item.downloaded, task.total_downloaded)
                    item.total_size = item.total_size or task.total_size
                    item.status = (QueueItem.PAUSED if item.downloaded
                                   else QueueItem.QUEUED)
        self._set_controls(False)
        # Last chance to remember the list: this is the write that makes
        # "pause it, close the program, open it tomorrow" mean anything.
        self._save_queue(force=True)
    
    @safe_slot
    def _on_progress(self, task: DownloadTask):
        if task is not self.current_task:
            return  # a callback from the download that just ended
        note = getattr(task, "resume_note", "")
        if note and not getattr(task, "_resume_note_shown", False):
            # The engine decided the bytes on disk could not be trusted. Worth
            # a line on screen: a download starting at 0% again looks like a
            # bug unless something says why.
            task._resume_note_shown = True
            self._show_status(note, msecs=15000)
        progress = int(task.progress * 100)
        self.progress_bar.setValue(progress)
        
        speed = task.combined_throughput / (1024 * 1024)  # MB/s
        self.speed_label.setText(f"Speed: {speed:.2f} MB/s")
        
        if task.eta > 0:
            mins, secs = divmod(int(task.eta), 60)
            self.eta_label.setText(f"ETA: {mins}m {secs}s")
        else:
            self.eta_label.setText("ETA: --")
        
        total_mb = task.total_size / (1024 * 1024)
        downloaded_mb = task.total_downloaded / (1024 * 1024)
        self.size_label.setText(f"Size: {downloaded_mb:.1f} / {total_mb:.1f} MB")
        
        # Update graph
        self.throughput_graph.add_point(speed)
        
        # Global segment count (single figure, not per-link)
        complete_count = sum(1 for c in task.chunks if c.is_complete)
        self.segments_label.setText(f"Segments: {complete_count}/{len(task.chunks)}")
        
        # Update chunk table
        self._update_chunk_table(task)
        
        # Update the current queue item's progress
        if self._current_item is not None and task is self.current_task:
            self._current_item.total_size = task.total_size
            self._current_item.downloaded = task.total_downloaded
            self._item_progress.emit(self._current_item)

        # Progress arrives twice a second; the saved list is allowed to lag
        # that by the store's own interval. It is display state, and rewriting
        # a file that often is disk wear for nothing.
        self._save_queue(force=False)
    
    @safe_slot
    def _on_chunk_complete(self, chunk: DownloadChunk):
        if self.current_task:
            self._update_chunk_table(self.current_task)
    
    # ------------------------------------------------------------------
    # Queue table
    # ------------------------------------------------------------------

    _STATUS_COLORS = {
        QueueItem.QUEUED: QColor(150, 150, 150),
        QueueItem.DOWNLOADING: QColor(33, 150, 243),
        QueueItem.PAUSED: QColor(255, 152, 0),
        QueueItem.FINISHED: QColor(76, 175, 80),
        QueueItem.FAILED: QColor(244, 67, 54),
        QueueItem.CANCELLED: QColor(120, 120, 120),
    }
    
    def _find_row(self, item: QueueItem) -> int:
        """Row index of an item by identity, or -1 if it has left the queue."""
        with self._queue_lock:
            return self._find_row_locked(item)

    def _find_row_locked(self, item: QueueItem) -> int:
        for i, it in enumerate(self._queue_items):
            if it is item:
                return i
        return -1
    
    @safe_slot
    def _rebuild_queue_table(self):
        items = self._snapshot_items()
        self.queue_table.setRowCount(len(items))
        
        if items:
            queued = sum(1 for i in items if i.status == QueueItem.QUEUED)
            self.queue_count_label.setText(f"{len(items)} items ({queued} queued)")
        else:
            self.queue_count_label.setText("empty")
        
        for row, item in enumerate(items):
            self._fill_item_row(row, item)
    
    def _fill_item_row(self, row: int, item: QueueItem):
        # File name (with URL + path tooltip)
        file_item = QTableWidgetItem(item.display_name)
        file_item.setToolTip(f"{item.url}\n\n{item.save_path}")
        self.queue_table.setItem(row, 0, file_item)
        
        # Status
        status_item = QTableWidgetItem(item.status)
        status_item.setForeground(self._STATUS_COLORS.get(item.status, QColor(150, 150, 150)))
        if item.error:
            status_item.setToolTip(item.error)
        self.queue_table.setItem(row, 1, status_item)
        
        # Progress
        prog_item = QTableWidgetItem(item.progress_text())
        if item.error:
            prog_item.setToolTip(item.error)
        self.queue_table.setItem(row, 2, prog_item)
        
        # Action buttons
        btns = QWidget()
        bl = QHBoxLayout(btns)
        bl.setContentsMargins(0, 0, 0, 0)
        bl.setSpacing(2)
        
        up = QPushButton("\u2191")
        down = QPushButton("\u2193")
        delete = QPushButton("\u2715")
        for b in (up, down, delete):
            b.setFixedWidth(28)
            b.setFixedHeight(22)
        
        up.setToolTip("Move up in queue")
        down.setToolTip("Move down in queue")
        delete.setToolTip("Remove from queue" +
                         (" (cancels the download)" if item is self._current_item else ""))
        
        is_queued = item.status == QueueItem.QUEUED
        up.setEnabled(is_queued)
        down.setEnabled(is_queued)
        delete.setEnabled(True)
        
        up.clicked.connect(lambda _c, i=item: self._on_move_item(i, -1))
        down.clicked.connect(lambda _c, i=item: self._on_move_item(i, +1))
        delete.clicked.connect(lambda _c, i=item: self._on_delete_item(i))
        
        bl.addWidget(up)
        bl.addWidget(down)
        bl.addWidget(delete)
        bl.addStretch()
        self.queue_table.setCellWidget(row, 3, btns)
    
    @safe_slot
    def _on_item_status(self, item: QueueItem):
        row = self._find_row(item)
        if row == -1:
            return
        
        status_item = self.queue_table.item(row, 1)
        if status_item:
            status_item.setText(item.status)
            status_item.setForeground(self._STATUS_COLORS.get(item.status, QColor(150, 150, 150)))
            status_item.setToolTip(item.error)
        
        # Re-evaluate button enabled state (queued <-> other)
        widget = self.queue_table.cellWidget(row, 3)
        if widget:
            buttons = widget.findChildren(QPushButton)
            if len(buttons) >= 2:
                buttons[0].setEnabled(item.status == QueueItem.QUEUED)
                buttons[1].setEnabled(item.status == QueueItem.QUEUED)
        # What the row says now is what the next start should say: a download
        # that ends or is paused between saves must not come back claiming to
        # be running.
        self._save_queue()
    
    @safe_slot
    def _on_item_progress(self, item: QueueItem):
        row = self._find_row(item)
        if row == -1:
            return
        prog_item = self.queue_table.item(row, 2)
        if prog_item:
            prog_item.setText(item.progress_text())
            prog_item.setToolTip(item.error)
    
    @safe_slot
    def _on_item_started(self):
        """A new queue item began downloading: reset per-file widgets."""
        self.progress_bar.setValue(0)
        self.pause_btn.setText("Pause")
        self.throughput_graph.clear()
        # The connection rows stay: they describe the PC's adapters, not this
        # file. Their numbers fall back to empty with the new task's own stats.
        self._refresh_link_rows()
        # Otherwise the previous file's speed, ETA and size stay on screen
        # while this one is still doing its HEAD request.
        self.speed_label.setText("Speed: --")
        self.eta_label.setText("ETA: --")
        self.size_label.setText("Size: --")
        self.segments_label.setText("Segments: --")
    
    @safe_slot
    def _on_queue_finished(self, message: str):
        self._set_controls(False)
        self.pause_btn.setText("Pause")
        self._rebuild_queue_table()
        self._show_status(message)
        self._maybe_shut_down()

    def _maybe_shut_down(self):
        """Power the PC off once a queue has ended by itself, if that is armed.

        The box is read here rather than when Start was pressed: it is ticked
        for an unattended run, and may be ticked halfway through one.

        A run that finished nothing leaves the PC on. So does a queue stopped
        by hand — Clear Queue, closing the window — because that means somebody
        is at the PC, and a shut-down nobody asked for is the worst possible
        answer to "I stopped it".
        """
        if not self.shutdown_check.isChecked():
            return
        if not self._queue_ended_naturally:
            return
        items = self._snapshot_items()
        finished = sum(1 for i in items if i.status == QueueItem.FINISHED)
        if not finished:
            self._show_status(
                "The queue ended without a finished download — leaving the PC on",
                msecs=15000)
            return
        if not self._request_shutdown():
            self._show_status(
                "All downloads finished, but Windows would not accept the "
                "shut-down request — see the log", msecs=15000)
            return
        # The box stays ticked on purpose: unticking it is how the shut-down is
        # called off, and it must be obvious what to untick. Unticking also
        # disarms it for the next run.
        self._shutdown_pending = True
        self._show_status(
            f"All downloads finished — Windows will shut down in "
            f"{SHUTDOWN_GRACE_SECONDS} seconds. Untick the box (or run "
            f"'shutdown /a') to call it off.", msecs=0)

    @safe_slot
    def _on_shutdown_toggled(self, checked: bool):
        """Unticking the box after the fact calls off a shut-down on its way."""
        if checked or not self._shutdown_pending:
            return
        self._shutdown_pending = False
        if self._cancel_shutdown():
            self._show_status("Shut-down cancelled — the PC stays on")
        else:
            self._show_status("Could not call off the shut-down — run "
                              "'shutdown /a' instead", msecs=15000)

    def _request_shutdown(self) -> bool:
        """Ask Windows to power off after the grace period."""
        try:
            run_shutdown("/s", "/t", str(SHUTDOWN_GRACE_SECONDS))
            logger.info("Shut-down requested in %s s", SHUTDOWN_GRACE_SECONDS)
            return True
        except Exception:
            logger.exception("Could not ask Windows to shut down")
            return False

    def _cancel_shutdown(self) -> bool:
        """Call off a shut-down this program asked for."""
        try:
            run_shutdown("/a")
            logger.info("Pending shut-down cancelled")
            return True
        except Exception:
            logger.exception("Could not cancel the pending shut-down")
            return False
    
    @safe_slot
    def _on_move_item(self, item: QueueItem, delta: int):
        """Move a queued item up/down. Only queued items can be reordered."""
        if item.status != QueueItem.QUEUED:
            return
        with self._queue_lock:
            idx = self._find_row_locked(item)
            new_idx = idx + delta
            if idx == -1 or not (0 <= new_idx < len(self._queue_items)):
                return
            if self._queue_items[new_idx].status != QueueItem.QUEUED:
                return
            self._queue_items[idx], self._queue_items[new_idx] = (
                self._queue_items[new_idx], self._queue_items[idx]
            )
        self._rebuild_queue_table()
        # The order is part of what is remembered: the queue should come back
        # in the order the user put it in, not in the order they typed it.
        self._save_queue()
    
    @safe_slot
    def _on_delete_item(self, item: QueueItem):
        """Remove an item. Deleting the active item cancels its download."""
        current = item is self._current_item
        delete_file = False
        if current and not self._closing:
            task = self.current_task
            if task is not None and task.status not in TERMINAL_TASK_STATUSES:
                # The same bytes are at stake as with the Cancel button, so the
                # same question is asked: one click on a ✕ must not be able to
                # throw away a download that took an hour.
                answer = self._ask_cancel_keeps_file(
                    "Remove this download from the queue?")
                if answer is None:
                    return
                delete_file = answer
        with self._queue_lock:
            if item in self._queue_items:
                self._queue_items.remove(item)
            if current:
                item.status = QueueItem.CANCELLED
                self._current_item = None
        if current:
            task = self.current_task
            if task is not None and task.status not in TERMINAL_TASK_STATUSES:
                self._cancel_deleted_file = delete_file
                # Cancelling joins worker threads: never do that holding the
                # queue lock, or the queue worker could deadlock against us.
                self.downloader.cancel(task, delete_file=delete_file)
        self._rebuild_queue_table()
        # Remove means remove: the row should not reappear on the next start.
        self._save_queue()
    
    @safe_slot
    def _on_complete(self, task: DownloadTask):
        if self._closing:
            # Cancelling the last download on the way out reports through this
            # same callback; a modal here would block the exit on a dialog
            # whose parent window is already gone.
            return
        if self._queue_running:
            # Queue worker drives item transitions; keep the old modal
            # behavior only for a single-item queue.
            # The engine ticks progress every 0.5s, so a short file can finish
            # before the first tick and leave the bar at 0, or at whatever the
            # previous file reached. Now the answer is known: show it.
            self.progress_bar.setValue(100 if task.status == "complete"
                                       else min(100, int(task.progress * 100)))
            if len(self._snapshot_items()) == 1:
                if task.status == "cancelled":
                    kept = ("Partial file deleted."
                            if self._cancel_deleted_file
                            else f"Partial data kept:\n{task.write_path}")
                    QMessageBox.information(
                        self, "Download Cancelled",
                        f"Download cancelled.\n{kept}\n\n"
                        f"Downloaded: {task.total_downloaded / (1024*1024):.1f} MB"
                    )
                else:
                    QMessageBox.information(
                        self, "Download Complete",
                        f"File saved to:\n{task.save_path}\n\n"
                        f"Time: {task.elapsed_time:.1f}s\n"
                        f"Avg Speed: {task.combined_throughput / (1024*1024):.2f} MB/s"
                    )
            return
        # No queue active (safety fallback)
        self._set_controls(False)
        self.pause_btn.setText("Pause")
        # A cancelled download is not 100% done
        self.progress_bar.setValue(min(100, int(task.progress * 100)))
    
    @safe_slot
    def _on_error(self, task: DownloadTask, error: str):
        self._last_error = error
        if self._current_item is not None and task is self.current_task:
            self._current_item.error = error
            self._item_progress.emit(self._current_item)
            # The reason belongs in the saved row too: it is the only place the
            # user will look for it after a restart.
            self._save_queue()
        
        self.pause_btn.setText("Pause")
        self._show_status(f"Download failed: {error}", 12000)
        
        if self._closing:
            return
        
        if self._queue_running:
            # Multi-item: stay quiet, the row shows the error.
            # Single item: keep the old modal.
            if len(self._snapshot_items()) == 1:
                QMessageBox.critical(self, "Download Failed", error)
            return
        
        self._set_controls(False)
        QMessageBox.critical(self, "Download Failed", error)
    
    def _update_chunk_table(self, task: Optional[DownloadTask] = None):
        """One row per connection: its include box, and what it is doing now.

        The rows come from the health monitor rather than from the download, and
        that is the point: a connection that has not taken a chunk yet still
        needs a row, or the box that would put it back into the pool would only
        appear after it had already been left out. What this download fetched
        over each link fills in the numbers; a connection it never used shows
        dashes.

        The status column has to be about now, not about the start of the
        download: a link that went away two minutes ago is not active just
        because it did a segment at the beginning. So each row reads what this
        download's worker published about itself, and what the health monitor
        currently thinks of that adapter. Speed only shows on a row that can
        still be moving: it falls to zero once nothing has arrived for
        LINK_STALL_SECONDS, and stays at zero on a link that is down, parked,
        finished or kept for something else.
        """
        monitor = self._monitor()
        try:
            health = monitor.get_links() if monitor else {}
        except Exception as e:
            logger.warning(f"Could not read link health for the table: {e}")
            health = {}

        link_stats = getattr(task, '_link_stats', {}) if task else {}
        names = sorted(set(health) | set(link_stats), key=lambda n: n.lower())
        self._sync_link_rows(names)

        now = time.time()
        total_bytes = sum(s["bytes_downloaded"] for s in link_stats.values())

        for i, name in enumerate(names):
            link = health.get(name)
            stats = link_stats.get(name)
            self._link_box(i, link, name)

            if link is not None and link.user_disabled:
                # Not idle and not broken: kept for the rest of the PC. The
                # difference matters when the question is why a download is slow.
                status = "free"
            elif link is not None and link.state is LinkState.DOWN:
                status = "down"          # gone at the adapter level
            elif link is not None and link.state is LinkState.DEGRADED:
                status = "unstable"
            elif stats is None:
                # Up and ticked; this download simply has not used it.
                status = "idle"
            else:
                state = stats.get("state", LINK_DOWNLOADING)
                moved_at = stats.get("last_byte_ts") or 0.0
                stalled = 0.0 < moved_at < now - LINK_STALL_SECONDS
                if state == LINK_PARKED:
                    status = "down"       # this download gave up on it
                elif state == LINK_DONE:
                    status = "done"
                elif state == LINK_STOPPED:
                    status = "stopped"
                elif any(c.link_name == name and c.is_failed for c in task.chunks):
                    status = "failed"
                elif state == LINK_IDLE:
                    # Up and ready; the queue just has nothing for it right now.
                    status = "idle"
                elif stalled:
                    status = "stalled"    # says it is working, has moved nothing
                elif state == LINK_DOWNLOADING:
                    status = "active"
                else:
                    status = "idle"

            if stats is None:
                segs, mb_txt, pct_txt, speed_txt = "0", "0.0 MB", "—", "—"
            else:
                got = stats["bytes_downloaded"]
                segs = str(stats["segments_completed"])
                mb_txt = f"{got / 1024 / 1024:.1f} MB"
                pct_txt = f"{(got / total_bytes * 100) if total_bytes else 0:.1f}%"
                # A speed is only worth showing on a row that can still be
                # moving bytes. Nothing makes a table read like a snapshot more
                # surely than a connection that went away five seconds ago still
                # reporting megabytes a second.
                moving = status in ("active", "unstable")
                speed_txt = (f"{stats['current_speed'] / 1024 / 1024:.1f} MB/s"
                             if moving else "0.0 MB/s")

            self.chunk_table.setItem(i, 1, QTableWidgetItem(name))
            self.chunk_table.setItem(i, 2, QTableWidgetItem(segs))
            self.chunk_table.setItem(i, 3, QTableWidgetItem(mb_txt))
            self.chunk_table.setItem(i, 4, QTableWidgetItem(pct_txt))
            self.chunk_table.setItem(i, 5, QTableWidgetItem(speed_txt))

            status_item = QTableWidgetItem(status)
            if status == "active":
                status_item.setForeground(QColor(76, 175, 80))
            elif status in ("failed", "down"):
                status_item.setForeground(QColor(244, 67, 54))
            elif status in ("stalled", "unstable"):
                status_item.setForeground(QColor(255, 152, 0))
            elif status == "done":
                status_item.setForeground(QColor(120, 144, 156))
            elif status == "free":
                status_item.setForeground(QColor(158, 158, 158))
            self.chunk_table.setItem(i, 6, status_item)


class MainWindow(QMainWindow):
    """Main application window."""

    # Settings worth remembering, and the widget holding each. Anything not
    # listed here is decided again on every start, which is what made the
    # Settings tab feel like it had been thrown away.
    _SETTING_FIELDS = (
        ("max_retries", "max_retries_spin"),
        ("segment_size_mb", "min_chunk_spin"),
        ("ping_interval", "ping_interval_spin"),
        ("throughput_interval", "throughput_interval_spin"),
        ("proxy_port", "proxy_port_spin"),
        ("operation_mode", "mode_combo"),
    )

    def __init__(self, store=None):
        super().__init__()
        # Injectable so a test can point the whole window at a scratch folder
        # instead of the user's real download list and settings.
        self._store = store or session.Store()

        # Core components
        self.health_monitor = HealthMonitor()
        self.downloader = ParallelDownloader(health_monitor=self.health_monitor)
        self.load_balancer = LoadBalancer(health_monitor=self.health_monitor)
        self.socks_proxy = SOCKS5Proxy(load_balancer=self.load_balancer, port=1080)
        
        self._setup_ui()
        self._load_settings()
        self._start_monitoring()
    
    def _setup_ui(self):
        self.setWindowTitle("LinkFusion - Multi-Connection Accelerator")
        self.setMinimumSize(900, 700)
        
        # Center window
        screen = QApplication.primaryScreen().availableGeometry()
        size = self.geometry()
        self.move(
            (screen.width() - size.width()) // 2,
            (screen.height() - size.height()) // 2,
        )
        
        # Central widget with tabs
        central = QWidget()
        self.setCentralWidget(central)
        main_layout = QVBoxLayout(central)
        
        # Tab widget
        self.tabs = QTabWidget()
        
        # Tab 1: Interface Monitor
        self.monitor_widget = InterfaceMonitorWidget(
            self.health_monitor,
            is_downloading=lambda: self.download_panel.queue_running)
        self.tabs.addTab(self.monitor_widget, "📡 Interfaces")
        
        # Tab 2: Download Accelerator
        self.download_panel = DownloadPanel(self.downloader, store=self._store,
                                            health_monitor=self.health_monitor)
        self.tabs.addTab(self.download_panel, "⬇ Download Accelerator")
        
        # Tab 3: Settings
        settings_widget = self._create_settings_tab()
        self.tabs.addTab(settings_widget, "⚙ Settings")
        
        main_layout.addWidget(self.tabs)
        
        # Status bar
        self.statusBar().showMessage("Ready")
    
    def _create_settings_tab(self) -> QWidget:
        widget = QWidget()
        layout = QVBoxLayout(widget)
        
        # Mode selection
        mode_group = QGroupBox("Operation Mode")
        mode_layout = QVBoxLayout()
        
        self.mode_combo = QComboBox()
        self.mode_combo.addItems([
            "Download Accelerator (Parallel Segmented)",
            "SOCKS5 Proxy (Multi-WAN Balancing)",
            "Both",
        ])
        mode_layout.addWidget(self.mode_combo)
        mode_group.setLayout(mode_layout)
        layout.addWidget(mode_group)
        
        # Proxy status
        proxy_group = QGroupBox("SOCKS5 Proxy")
        proxy_layout = QVBoxLayout()
        
        # Status + port control row
        status_row = QHBoxLayout()
        self.proxy_status_label = QLabel("🟢 Running on 127.0.0.1:1080")
        proxy_status_font = self.proxy_status_label.font()
        proxy_status_font.setBold(True)
        self.proxy_status_label.setFont(proxy_status_font)
        status_row.addWidget(self.proxy_status_label, 1)
        
        self.proxy_port_spin = QSpinBox()
        self.proxy_port_spin.setRange(1024, 65535)
        self.proxy_port_spin.setValue(1080)
        self.proxy_port_spin.setFixedWidth(80)
        status_row.addWidget(QLabel("Port:"))
        status_row.addWidget(self.proxy_port_spin)
        
        self.restart_proxy_btn = QPushButton("Restart Proxy")
        self.restart_proxy_btn.clicked.connect(self._restart_proxy)
        status_row.addWidget(self.restart_proxy_btn)
        
        proxy_layout.addLayout(status_row)
        
        proxy_help = QLabel(
            "Configure browsers/apps to use SOCKS5 proxy at 127.0.0.1:<port>."
            " Connections will be balanced across available interfaces, except"
            " the ones unticked under Download Chunks."
        )
        proxy_help.setWordWrap(True)
        proxy_help.setStyleSheet("color: gray;")
        proxy_layout.addWidget(proxy_help)
        proxy_group.setLayout(proxy_layout)
        layout.addWidget(proxy_group)
        
        # Download settings
        dl_group = QGroupBox("Download Settings")
        dl_layout = QFormLayout()
        
        self.max_retries_spin = QSpinBox()
        # A download must always attempt each segment at least once; 0 here
        # used to mean "give up without a real retry".
        self.max_retries_spin.setRange(1, 10)
        self.max_retries_spin.setValue(3)
        dl_layout.addRow("Max Retries per Segment:", self.max_retries_spin)
        
        self.min_chunk_spin = QSpinBox()
        self.min_chunk_spin.setRange(1, 256)
        self.min_chunk_spin.setValue(DEFAULT_SEGMENT_SIZE // (1024 * 1024))
        self.min_chunk_spin.setSuffix(" MB")
        dl_layout.addRow("Segment Size (work unit):", self.min_chunk_spin)
        
        dl_group.setLayout(dl_layout)
        layout.addWidget(dl_group)
        
        # Health monitor settings
        health_group = QGroupBox("Health Monitor Settings")
        health_layout = QFormLayout()
        
        self.ping_interval_spin = QSpinBox()
        self.ping_interval_spin.setRange(1, 60)
        self.ping_interval_spin.setValue(2)
        self.ping_interval_spin.setSuffix(" sec")
        health_layout.addRow("Ping Interval:", self.ping_interval_spin)
        
        self.throughput_interval_spin = QSpinBox()
        self.throughput_interval_spin.setRange(10, 300)
        self.throughput_interval_spin.setValue(30)
        self.throughput_interval_spin.setSuffix(" sec")
        health_layout.addRow("Throughput Probe Interval:", self.throughput_interval_spin)
        
        health_group.setLayout(health_layout)
        layout.addWidget(health_group)
        
        # Apply button
        apply_btn = QPushButton("Apply Settings")
        apply_btn.clicked.connect(self._apply_settings)
        layout.addWidget(apply_btn)
        
        layout.addStretch()
        return widget
    
    @safe_slot
    def _apply_settings(self):
        self._apply_engine_settings()
        self._apply_proxy_mode()
        self._save_settings()
        self.statusBar().showMessage("Settings applied")

    def _apply_engine_settings(self):
        """Push the numbers in the Settings tab into the objects that use them."""
        self.downloader.max_retries = max(1, self.max_retries_spin.value())
        self.downloader.segment_size = self.min_chunk_spin.value() * 1024 * 1024
        self.health_monitor.check_interval = self.ping_interval_spin.value()
        self.health_monitor.throughput_interval = self.throughput_interval_spin.value()

    def _setting_values(self) -> Dict:
        values = {}
        for key, attr in self._SETTING_FIELDS:
            widget = getattr(self, attr, None)
            if widget is None:
                continue
            values[key] = (widget.currentText() if isinstance(widget, QComboBox)
                           else widget.value())
        return values

    def _save_settings(self):
        try:
            self._store.save_settings(self._setting_values())
        except Exception:
            # Settings are worth having next time; they are never worth an
            # error dialog in front of a download that is running.
            logger.exception("Could not save the settings")

    def _load_settings(self):
        """Put yesterday's values back before anything reads them.

        Done between building the widgets and starting the monitor: the spin
        boxes have to hold the saved numbers when they are first drawn, and the
        engine has to be running with them, or the window shows one thing and
        downloads another.
        """
        values = self._store.load_settings()
        for key, attr in self._SETTING_FIELDS:
            if key not in values:
                continue
            widget = getattr(self, attr, None)
            if widget is None:
                continue
            if isinstance(widget, QComboBox):
                index = widget.findText(str(values[key]))
                if index == -1:
                    logger.warning(f"Saved operation mode {values[key]!r} is no "
                                   f"longer one of the choices")
                else:
                    widget.setCurrentIndex(index)
                continue
            try:
                widget.setValue(int(values[key]))
            except (TypeError, ValueError):
                # A spin box clamps, so an out-of-range number lands on the
                # nearest edge rather than being rejected outright.
                logger.warning(f"Saved setting {key}={values[key]!r} is not usable")
        self._apply_engine_settings()

    def _apply_proxy_mode(self, startup: bool = False):
        """Bring the proxy in line with the Operation Mode and Port fields.

        Both used to be half-wired: the port only took effect via 'Restart
        Proxy', and the mode was ignored until the first Apply, so the app
        bound port 1080 on every start whatever the user had chosen.
        """
        want_proxy = "Proxy" in self.mode_combo.currentText() or \
            "Both" in self.mode_combo.currentText()
        port = self.proxy_port_spin.value()

        if want_proxy:
            if not self.socks_proxy.is_running:
                self.socks_proxy.port = port
                started = self.socks_proxy.start()
            elif port != self.socks_proxy.port:
                self.socks_proxy.stop()
                self.socks_proxy.port = port
                started = self.socks_proxy.start()
            else:
                started = True
            if not started:
                message = (f"Could not bind SOCKS5 proxy to port {port} "
                           "(likely already in use). Change the port and retry.")
                if startup:
                    # A proxy that cannot listen is not a reason to refuse to
                    # open the window: downloads work without it.
                    self.statusBar().showMessage(f"Warning: {message}", 12000)
                else:
                    QMessageBox.warning(self, "Proxy Unavailable", message)
        elif self.socks_proxy.is_running:
            self.socks_proxy.stop()

        self._update_proxy_status()

    @safe_slot
    def _restart_proxy(self):
        """Restart proxy with new port."""
        new_port = self.proxy_port_spin.value()
        self.socks_proxy.stop()
        self.socks_proxy.port = new_port
        if self.socks_proxy.start():
            self._update_proxy_status()
            self.statusBar().showMessage(f"Proxy restarted on port {new_port}")
        else:
            self._update_proxy_status()
            QMessageBox.warning(self, "Proxy Unavailable",
                f"Could not bind SOCKS5 proxy to port {new_port} "
                "(likely already in use). Try a different port.")
            self.statusBar().showMessage("Proxy restart failed")
    
    def _update_proxy_status(self):
        """Update the proxy status label."""
        if self.socks_proxy.is_running:
            self.proxy_status_label.setText(
                f"🟢 Running on 127.0.0.1:{self.socks_proxy.port}"
            )
        else:
            self.proxy_status_label.setText(
                f"🔴 Stopped (port {self.socks_proxy.port})"
            )
    
    def _start_monitoring(self):
        self.health_monitor.start()
        self.load_balancer.start()
        # Respect the Operation Mode the window opens with, rather than
        # binding a local proxy port before the user asked for one.
        self._apply_proxy_mode(startup=True)

    def report_internal_error(self):
        """Called when an unexpected error is caught on our behalf."""
        self.statusBar().showMessage(
            f"An internal error was caught and logged - see {log_file_path()}",
            20000)

    @safe_slot
    def closeEvent(self, event):
        """Stop every background thread, with a bounded worst case."""
        self.statusBar().showMessage("Shutting down...")
        logger.info("Window closing: stopping download queue, monitor, balancer, proxy")
        self.download_panel._shutdown()
        # One component failing to stop must not skip the others: a leaked
        # proxy port is worse than a slow exit.
        for name, stop in (("health monitor", self.health_monitor.stop),
                           ("load balancer", self.load_balancer.stop),
                           ("SOCKS5 proxy", self.socks_proxy.stop)):
            try:
                stop()
            except Exception:
                logger.exception(f"Error stopping the {name}")
        logger.info("Shutdown complete")
        event.accept()


def run_gui():
    """Launch the GUI application."""
    log_path = install_file_logging()
    threading.excepthook = _thread_excepthook
    sys.excepthook = _gui_excepthook
    logger.info(f"LinkFusion GUI starting (log: {log_path})")

    app = QApplication(sys.argv)
    app.setStyle("Fusion")  # Cross-platform style
    
    try:
        window = MainWindow()
    except Exception:
        logger.exception("LinkFusion could not start")
        QMessageBox.critical(
            None, "LinkFusion",
            "LinkFusion could not start.\n\n"
            f"Details were written to the log file:\n{log_path}")
        sys.exit(1)

    window.show()
    
    sys.exit(app.exec())


def _gui_excepthook(etype, value, tb):
    """Last resort for anything raised outside event delivery (startup)."""
    logger.critical("Unhandled error:\n%s",
                    "".join(traceback.format_exception(etype, value, tb)))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_gui()
