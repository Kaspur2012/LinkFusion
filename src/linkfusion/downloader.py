"""
Parallel Segmented Downloader

Splits a single file download across multiple network interfaces using
HTTP Range requests. Uses a segmented work-queue approach: the file is
split into many small fixed-size segments (16MB each), and each link
gets one worker thread that continuously pulls segments from a shared
queue. Faster links naturally complete more segments — self-balancing
with no upfront ratio estimation needed.

Requires server support for HTTP Range requests (Accept-Ranges: bytes),
which most CDNs and file hosts provide.

Failure and resilience rules (see docs/README "What happens when a link drops"):
  * Every segment has a bounded number of lifetimes. A segment that keeps
    failing is marked failed instead of bouncing around the queue forever, so
    a task always reaches a terminal state.
  * Errors are classified: a server refusal (404/403, Range ignored) fails
    fast, while a network blip is retried and re-handoff'ed.
  * A worker whose link goes DOWN parks instead of exiting, and re-resolves
    the link's IP when it comes back (a reconnect may bring a new address).
  * Links that come back mid-download are adopted with a fresh worker, so
    capacity regained after a reconnect is actually used.
  * Bytes are written to a '.part' sibling and renamed on success, so the
    destination is never a full-size partial file.
"""

import http.client
import os
import queue
import shutil
import socket
import tempfile
import threading
import time
import logging
from typing import Dict, List, Optional, Callable
from pathlib import Path

import requests

from linkfusion.models import LinkStatus, DownloadChunk, DownloadTask
from linkfusion.nic import SocketBinder, _make_session
from linkfusion.health import HealthMonitor
from linkfusion.session import DownloadRecord, FLUSH_INTERVAL, PART_SUFFIX

logger = logging.getLogger(__name__)

# Default segment size: 96MB. Work-stealing gives rebalancing even with large
# segments — an idle link takes the tail off a slow one — so the unit is chosen
# for the other side of the balance: one Range request and one set of retry
# bookkeeping per segment. At 16 MB a 100 GB file is 6400 requests; at 96 MB it
# is 1066. The cost of a bigger unit is what an interrupted segment loses, and
# that is now bounded by a pause rather than by a restart.
DEFAULT_SEGMENT_SIZE = 96 * 1024 * 1024

# Live work-stealing tunables
MIN_STEAL_REMAINING = 4 * 1024 * 1024     # don't steal unless victim has >=4MB left
STEAL_SAFETY_MARGIN = 512 * 1024          # buffer past current progress before cutoff
MIN_SPLIT_REMAINDER = 512 * 1024          # remainder segment must be worth creating
IDLE_POLL_INTERVAL = 0.5                  # seconds a worker blocks waiting for new/stolen work

# Termination tunables — a download must always reach a terminal state
MAX_SEGMENT_CYCLES = 4        # hand-offs a segment gets before it is declared failed
RECONNECT_PATIENCE = 120.0    # tolerate zero usable links for this long
STALL_TIMEOUT = 180.0         # abort if not a single byte moves for this long
LINK_POLL_INTERVAL = 1.0      # how often a parked worker re-checks its link
CANCEL_JOIN_BUDGET = 5.0      # total seconds cancel() will wait for workers

# Suffix used while downloading; renamed away only on success. Named in
# linkfusion.session, which also names the progress record that sits beside it.

# HTTP statuses that are worth retrying rather than giving up on
TRANSIENT_STATUS = {408, 425, 429}

RETRY_BACKOFF_CAP = 10.0      # cap for the exponential retry backoff

# What a download's worker for a given link is doing right now, published per
# link in task._link_stats. This is the worker's own state, not the health
# monitor's opinion of the link: 'parked' means this download stopped pulling
# work on that link because the link went away.
LINK_STARTING = "starting"
LINK_DOWNLOADING = "downloading"
LINK_IDLE = "idle"          # link is fine, this download just has nothing for it
LINK_PARKED = "parked"      # link went away; worker is waiting for it back
LINK_DONE = "done"
LINK_STOPPED = "stopped"

# Bytes a worker accumulates before it reports them, so a 64 KiB read loop
# does not take the download lock 250 times a second. A second is ~15 MB of
# traffic, several UI ticks, and nothing a viewer would notice.
LINK_BYTE_CREDIT = 1024 * 1024

# Shortest span a link's speed is measured over. Credits land every
# LINK_BYTE_CREDIT bytes, so a fast link can land two of them inside a few
# milliseconds, and a megabyte over three milliseconds renders as 300 MB/s.
LINK_SPEED_WINDOW = 1.0


class PermanentDownloadError(Exception):
    """The server refused this file/range — retrying it will not help."""


class TransientDownloadError(Exception):
    """Network-level failure — worth retrying, possibly on another link."""


_TRANSIENT_EXCEPTIONS = (
    requests.exceptions.ConnectionError,     # includes DNS + reset + bind failures
    requests.exceptions.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
    requests.exceptions.TooManyRedirects,
    socket.timeout,
    http.client.HTTPException,
    ConnectionError,                          # builtin, covers BrokenPipe/Reset
    TimeoutError,                             # builtin, covers socket.timeout
)


def classify_error(exc: BaseException) -> str:
    """Classify an exception as 'permanent' or 'transient'.

    Anything we do not recognise is treated as transient: the per-segment
    hand-off cap bounds how often it can be retried, so an unknown error still
    terminates — it just gets the benefit of the doubt first.
    """
    if isinstance(exc, PermanentDownloadError):
        return "permanent"
    if isinstance(exc, TransientDownloadError):
        return "transient"
    if isinstance(exc, requests.exceptions.HTTPError):
        status = getattr(getattr(exc, "response", None), "status_code", 0) or 0
        if status in TRANSIENT_STATUS or status >= 500:
            return "transient"
        return "permanent"
    if isinstance(exc, ValueError):
        # Our own integrity checks (Range ignored, short body) raise these only
        # for protocol violations; genuine bad-input bugs fail the same way.
        return "permanent"
    if isinstance(exc, _TRANSIENT_EXCEPTIONS):
        return "transient"
    return "transient"


class ParallelDownloader:
    """
    Downloads a single file by splitting it into segments across multiple NICs.

    Uses a work-queue approach: segments are placed in a shared queue,
    and each link has one worker thread pulling segments until the queue
    is empty. Faster links naturally do more work.

    Usage:
        downloader = ParallelDownloader()
        task = downloader.create_task(url, save_path)
        downloader.run(task)
    """

    def __init__(self, health_monitor: Optional[HealthMonitor] = None,
                 max_retries: int = 3, segment_size: int = DEFAULT_SEGMENT_SIZE,
                 min_steal_remaining: int = MIN_STEAL_REMAINING,
                 steal_safety_margin: int = STEAL_SAFETY_MARGIN,
                 min_split_remainder: int = MIN_SPLIT_REMAINDER,
                 idle_poll_interval: float = IDLE_POLL_INTERVAL,
                 max_segment_cycles: int = MAX_SEGMENT_CYCLES,
                 reconnect_patience: float = RECONNECT_PATIENCE,
                 stall_timeout: float = STALL_TIMEOUT):
        self.health_monitor = health_monitor
        # 0 retries would mean "never even try", so clamp to one real attempt
        self.max_retries = max(1, int(max_retries))
        self.segment_size = segment_size
        self.min_steal_remaining = min_steal_remaining
        self.steal_safety_margin = steal_safety_margin
        self.min_split_remainder = min_split_remainder
        self.idle_poll_interval = idle_poll_interval
        self.max_segment_cycles = max(1, int(max_segment_cycles))
        self.reconnect_patience = reconnect_patience
        self.stall_timeout = stall_timeout

        self._lock = threading.Lock()

        # Progress callbacks
        self._on_progress: Optional[Callable] = None
        self._on_chunk_complete: Optional[Callable] = None
        self._on_complete: Optional[Callable] = None
        self._on_error: Optional[Callable] = None
        self._on_cancelled: Optional[Callable] = None

    def on_progress(self, callback: Callable):
        """Callback(task: DownloadTask) called on progress updates."""
        self._on_progress = callback

    def on_chunk_complete(self, callback: Callable):
        """Callback(chunk: DownloadChunk) called when a segment finishes."""
        self._on_chunk_complete = callback

    def on_complete(self, callback: Callable):
        """Callback(task: DownloadTask) called when download completes."""
        self._on_complete = callback

    def on_error(self, callback: Callable):
        """Callback(task: DownloadTask, error: str) called on errors."""
        self._on_error = callback

    def on_cancelled(self, callback: Callable):
        """Callback(task: DownloadTask) called when download is cancelled."""
        self._on_cancelled = callback

    def create_task(self, url: str, save_path: str) -> DownloadTask:
        """Create a download task (doesn't start downloading)."""
        return DownloadTask(url=url, save_path=save_path)

    # ------------------------------------------------------------------ run

    def run(self, task: DownloadTask) -> DownloadTask:
        """
        Run a download task. Non-blocking — starts threads and returns.
        Uses work-queue: one worker thread per link, pulling segments.

        Never raises: a setup failure leaves the task 'failed' with a reason,
        so callers polling task.status always see a terminal state.
        """
        task._cancel_event = threading.Event()
        task._pause_event = threading.Event()  # set() = paused
        task.status = "downloading"
        task.start_time = time.time()
        task._threads = []
        task._workers = {}
        task._fatal_error = None
        task._last_byte_ts = time.time()
        task._last_usable_ts = time.time()
        task._finalized = False
        task._part_path = task.save_path + PART_SUFFIX
        task._file = None
        task._file_lock = threading.Lock()
        # Resume bookkeeping. What is already on disk is discovered in
        # _prepare_resume, from the record sitting beside the file, rather than
        # from anything the caller remembers: the app may have been closed and
        # reopened between those two things happening.
        task._record = None
        task._resumed_bytes = 0
        task._head_headers = {}
        task._progress_written = 0.0
        task._progress_count = -1
        task._flush_in_flight = False
        task.resume_note = ""

        try:
            return self._run_inner(task)
        except Exception as e:
            logger.exception(f"Download setup failed: {e}")
            task.status = "failed"
            task.end_time = time.time()
            self._fire(self._on_error, task, f"Setup failed: {e}")
            return task

    def _run_inner(self, task: DownloadTask) -> DownloadTask:
        # Step 1: Get file info
        error = self._get_file_info(task)
        if error:
            task.status = "failed"
            task.end_time = time.time()
            if self._on_error:
                self._on_error(task, error)
            return task

        # Cancelled while we were doing the HEAD request — stop before we
        # create any file on disk (cancel() has already run its cleanup).
        if task._cancel_event.is_set():
            task.status = "cancelled"
            task.end_time = time.time()
            return task

        # Step 1b: Anything already on disk worth continuing from?
        record = self._prepare_resume(task)

        # Step 2: Get available links
        links = self._get_available_links()
        if not links:
            error = "No usable network interfaces available"
            task.status = "failed"
            task.end_time = time.time()
            if self._on_error:
                self._on_error(task, error)
            return task

        # Step 3: Split into segments or single-chunk fallback
        if task._supports_range:
            segments = self._split_into_segments(task.total_size)
        else:
            best_link = max(links, key=lambda l: l.weight)
            segments = [DownloadChunk(
                start_byte=0, end_byte=task.total_size - 1,
                link_name=best_link.name, max_retries=self.max_retries
            )]
        task.chunks = segments

        # Segments the record says are already in the file are never fetched
        # again. A segment counts only when one finished range covers all of
        # it: ranges are recorded per Range request, so a segment assembled
        # from two halves fetched at two different times is not evidence that
        # the seam was ever written.
        if record is not None:
            task._resumed_bytes = self._apply_resume(task, segments, record)

        # Step 4: Create shared segment queue — what is still outstanding.
        task._segment_queue = queue.Queue()
        for seg in segments:
            if seg.status == "complete":
                continue
            task._segment_queue.put(seg)

        # Step 5: Per-link stats tracking (for GUI aggregate display)
        task._link_stats: Dict[str, Dict] = {}
        for link in links:
            task._link_stats[link.name] = self._new_link_stats()

        logger.info(f"Starting download: {task.url}")
        logger.info(f"File size: {task.total_size} bytes")
        logger.info(f"Segments: {len(segments)}, Links: {len(links)}")
        if task._resumed_bytes:
            logger.info(f"Continuing from disk: {task._resumed_bytes} bytes "
                        f"already downloaded ({task.progress * 100:.1f}%)")

        # Step 6: Create the .part output file and open it once for the whole
        # download (see _create_output_file for why it is not extended up
        # front, and _write_at for why it is not opened per segment).
        self._create_output_file(task.write_path, task.total_size,
                                 already_on_disk=task._resumed_bytes)
        self._open_part_file(task)

        # Step 6b: The record for this download — the one being continued, or a
        # fresh one carrying the server's own description of the file, which is
        # what a later run checks the file against before trusting any bytes.
        task._record = record or self._new_record(task)
        if record is None:
            task._record.write([])

        # Step 7: Start one worker thread per LINK (not per segment)
        for link in links:
            task._workers[link.name] = self._spawn_worker(task, link)

        # Step 8: Start progress tracker
        tracker = threading.Thread(target=self._track_progress, args=(task, links),
                                  daemon=True, name="progress-tracker")
        tracker.start()
        task._threads.append(tracker)

        return task

    def _spawn_worker(self, task: DownloadTask, link: LinkStatus) -> threading.Thread:
        """Start a worker for a link and register it (used at start and on adopt)."""
        # An adopted link may never have been part of this download, so it
        # needs a stats row before its first byte has anywhere to be counted.
        with self._lock:
            stats = self._ensure_link_stats(task, link.name)
            if stats and stats.get("state") in (LINK_DONE, LINK_STOPPED):
                stats["state"] = LINK_STARTING
        t = threading.Thread(target=self._link_worker, args=(task, link),
                             daemon=True, name=f"worker-{link.name}")
        task._threads.append(t)
        task._workers[link.name] = t
        t.start()
        return t

    # ---------------------------------------------------------------- control

    def cancel(self, task: DownloadTask, delete_file: bool = True):
        """Cancel a running download and optionally delete the partial file."""
        if hasattr(task, '_cancel_event'):
            task._cancel_event.set()
        task.status = "cancelled"

        # Close in-flight sessions so blocked reads raise promptly. Snapshot
        # under the lock — workers mutate the list concurrently.
        with self._lock:
            sessions = list(getattr(task, '_active_sessions', []))
        for session in sessions:
            try:
                session.close()
            except Exception:
                pass

        # Wait for worker threads to close file handles — bounded overall, not
        # per thread, so callers (the GUI) cannot freeze for N links x 5s.
        deadline = time.time() + CANCEL_JOIN_BUDGET
        for t in getattr(task, '_threads', []):
            if "worker-" not in t.name:
                continue
            remaining = deadline - time.time()
            if remaining <= 0:
                break
            t.join(timeout=remaining)

        # Auto-delete incomplete file (the .part sidecar, and the destination
        # only if we had already renamed onto it)
        self._close_file(task)
        # Then write down what is on disk, now that nothing else is writing to
        # it: the workers have been joined and our own handle is closed, which
        # is the only moment asking for the data to be flushed is safe (see
        # DownloadRecord.write). Whatever happens next, this is the last answer
        # — kept, it is what a later start continues from; deleted, the record
        # goes with the file.
        self.flush_progress(task, force=True, sync=True)
        if delete_file:
            for path in (task.write_path, task.save_path if getattr(task, '_finalized', False) else None):
                if not path or not os.path.exists(path):
                    continue
                try:
                    os.remove(path)
                    logger.info(f"Cleaned up partial file: {path}")
                except Exception as e:
                    logger.warning(f"Could not delete partial file: {e}")
            self._retire_record(task)
        else:
            record = getattr(task, "_record", None)
            if record is not None and record.ranges:
                logger.info(f"Kept partial data for a later start: "
                            f"{task.write_path} ({record.describe()})")

        # Fire cancelled callback
        if self._on_cancelled:
            try:
                self._on_cancelled(task)
            except Exception as e:
                logger.error(f"Cancelled callback error: {e}")

    def pause(self, task: DownloadTask) -> bool:
        """Pause a running download.

        Workers finish the current 64KB block, hand back the rest of their
        segment and wait. Only an actively downloading task can be paused —
        otherwise pausing a finished/cancelled task would resurrect it and
        strand whoever is waiting for a terminal status.
        """
        if not hasattr(task, '_pause_event') or task.status != "downloading":
            return False
        task._pause_event.set()
        task.status = "paused"
        # Write the pause down where a later start can find it: pausing and
        # then closing the program is exactly the case the user means by
        # "remember where I was", and nothing else would have been written yet
        # if the pause came less than a flush interval after the last segment.
        self.flush_progress(task, force=True)
        logger.info(f"Download paused: {task.url}")
        return True

    def resume(self, task: DownloadTask) -> bool:
        """Resume a paused download.

        Deliberately does not touch segment state: an interrupted segment is
        requeued by the worker that owns it (which also preserves the bytes it
        already wrote), so the same byte range can never be fetched twice.
        """
        if not hasattr(task, '_pause_event') or task.status != "paused":
            return False
        task._pause_event.clear()
        task.status = "downloading"
        logger.info(f"Download resumed: {task.url}")
        return True

    # ---------------------------------------------------------------- resume

    def _prepare_resume(self, task: DownloadTask) -> Optional[DownloadRecord]:
        """Find progress left on disk and decide whether it may be used.

        Returns the record to skip bytes from, or None to fetch the whole file.
        Progress that fails the check is deleted instead of left to be
        re-examined at every start: once the file on the server is a different
        file, every byte already held belongs to the one that used to be there.
        """
        record = DownloadRecord.load_for(task.save_path)
        if record is None:
            return None

        part = getattr(task, "_part_path", None) or task.write_path
        try:
            part_size = os.path.getsize(part)
        except OSError:
            part_size = 0

        reason = record.why_not_usable_for(task.url, task.total_size,
                                           getattr(task, "_head_headers", {}),
                                           part_size)
        if reason is None:
            return record

        note = (f"Starting {os.path.basename(task.save_path)} from the "
                f"beginning: {reason}")
        logger.warning(note)
        task.resume_note = note
        record.discard()
        return None

    def _apply_resume(self, task: DownloadTask, segments: List[DownloadChunk],
                      record: DownloadRecord) -> int:
        """Mark the segments already on disk as complete; return their bytes.

        Runs while there is still one thread in the process, so no lock. The
        segments carry their full size as downloaded_bytes because that is what
        the progress figures are summed from — bytes this run will never fetch,
        and combined_throughput discounts them for the same reason.
        """
        resumed = 0
        for seg in segments:
            if record.covers(seg.start_byte, seg.end_byte):
                seg.status = "complete"
                seg.downloaded_bytes = seg.size
                resumed += seg.size
        task.total_downloaded = resumed
        return resumed

    def _new_record(self, task: DownloadTask) -> DownloadRecord:
        """A record carrying the server's own description of this file."""
        headers = getattr(task, "_head_headers", {}) or {}
        lowered = {str(k).lower(): str(v) for k, v in headers.items()
                   if k is not None and v is not None}
        return DownloadRecord(
            url=task.url,
            save_path=task.save_path,
            total_size=task.total_size,
            segment_size=self.segment_size,
            etag=lowered.get("etag", ""),
            last_modified=lowered.get("last-modified", ""),
        )

    def flush_progress(self, task: DownloadTask, force: bool = False,
                       sync: bool = False) -> bool:
        """Write down which ranges of this download are on disk right now.

        Called on a pause, on a partial file that is being kept, on a failure,
        and every FLUSH_INTERVAL while bytes are moving, so that closing the
        program — or having it closed by a crash — costs the seconds since the
        last write rather than the whole download. Never fatal: a record that
        cannot be written means a longer download later, not a failed one now.

        `sync` is for the one caller that has stopped the writers and closed
        the file: see DownloadRecord.write for why nobody else can afford it.
        """
        record = getattr(task, "_record", None)
        if record is None:
            return False
        if not force and task.status in ("cancelled", "complete"):
            # The record went away with the finished file, or with the partial
            # one that was deleted. Nothing left to describe.
            return False
        with self._lock:
            finished = [c for c in task.chunks if c.is_complete]
            ranges = [(c.start_byte, c.end_byte) for c in finished]
            task._progress_count = len(finished)
        if not force and ranges == record.ranges:
            return False   # nothing has finished since the last write
        task._progress_written = time.time()
        return record.write(ranges, sync=sync)

    def _schedule_progress_flush(self, task: DownloadTask):
        """Take the periodic write off the thread that reports progress.

        It is a small file and a rename, but a scanning antivirus or a busy
        disk can hold either up for long enough to be felt as a progress bar
        that has stopped, and the reporting loop has no reason to wait for one.
        One writer at a time per download: whatever finished while a write was
        running is simply in the next one.
        """
        if getattr(task, "_flush_in_flight", False):
            return
        task._flush_in_flight = True

        def _record_now():
            try:
                self.flush_progress(task)
            except Exception:
                logger.exception("Could not record download progress")
            finally:
                task._flush_in_flight = False

        threading.Thread(target=_record_now, name="progress-recorder",
                         daemon=True).start()

    def _retire_record(self, task: DownloadTask):
        """The file is finished, or thrown away: nothing is left to continue."""
        record = getattr(task, "_record", None)
        if record is not None:
            record.discard()
            task._record = None

    # ---------------------------------------------------------------- setup

    def _get_file_info(self, task: DownloadTask) -> Optional[str]:
        """Get file size and Range support via HEAD request. Returns error or None."""
        links = self._get_available_links()
        if not links:
            return "No usable network interfaces available"

        best_link = max(links, key=lambda l: l.weight)

        last_error = None
        for link in [best_link] + [l for l in links if l is not best_link]:
            try:
                result = SocketBinder.http_head_with_nic(
                    link.ip_address, task.url, timeout=15
                )
            except Exception as e:
                last_error = f"Failed to get file info: {e}"
                logger.warning(f"HEAD via {link.name} failed: {e}")
                continue

            if result["status_code"] in TRANSIENT_STATUS or result["status_code"] >= 500:
                last_error = f"Server returned status {result['status_code']}"
                logger.warning(f"HEAD via {link.name}: status {result['status_code']}")
                continue

            if result["status_code"] != 200:
                # A refusal is a refusal on every link — fail immediately
                return (f"Server returned status {result['status_code']}"
                        f" for {task.url}")

            task.total_size = result["content_length"]
            # Kept for the resume check: the validators a later run compares
            # the file against before it trusts a single byte of progress.
            task._head_headers = result.get("headers") or {}

            if not result["accept_ranges"]:
                logger.warning("Server does not support Range requests. "
                             "Falling back to single-link download.")
                task._supports_range = False
            else:
                task._supports_range = True

            if task.total_size == 0:
                return "File size is 0 or unknown"

            return None

        return last_error or "Failed to get file info"

    def _get_available_links(self) -> List[LinkStatus]:
        """Get available links for downloading."""
        if self.health_monitor:
            links = self.health_monitor.get_usable_links()
            if links:
                return links
            return []

        # Fallback: discover interfaces directly
        from linkfusion.nic import NICDiscovery
        from linkfusion.models import LinkStatus, LinkState

        interfaces = NICDiscovery.get_interfaces()
        links = []
        for iface in interfaces:
            ip = iface.get("ip_address", "")
            if ip:
                links.append(LinkStatus(
                    name=iface["name"],
                    ip_address=ip,
                    state=LinkState.UP,
                    avg_latency=50,
                    est_throughput=1024 * 1024,
                ))
        return links

    def _split_into_segments(self, total_size: int) -> List[DownloadChunk]:
        """
        Split file into many small fixed-size segments for dynamic work-stealing.

        Each segment is segment_size bytes (default 96MB). A fast link finishes
        segments quickly and pulls more from the queue — self-balancing with no
        upfront ratio estimation needed.
        """
        segments = []
        start = 0
        while start < total_size:
            end = min(start + self.segment_size - 1, total_size - 1)
            segments.append(DownloadChunk(
                start_byte=start,
                end_byte=end,
                max_retries=self.max_retries,
            ))
            start = end + 1
        return segments

    def _create_output_file(self, path: str, size: int, already_on_disk: int = 0):
        """Create the sidecar at zero length, and refuse a volume that cannot
        hold the download.

        This used to truncate the file to the full size up front, on the theory
        that parallel writers need somewhere to seek. Extending a file on
        Windows is not a metadata operation: it is a write of that many zeros,
        done synchronously by SetEndOfFile. Measured here on an NVMe volume, a
        16 GiB truncate took 35-50s and consumed the whole 16 GiB. The download
        that showed this up was a 102 GB model file: the queue read
        'Downloading', the per-link table stayed empty because no worker had
        been created yet, both links sat idle, and the drive wrote 102 GB of
        nothing for about four minutes.

        Letting the file grow as segments land pays only for gaps the download
        actually leaves behind. A 64 KiB write inside the file costs nothing;
        one 8 GiB past the end cost 3.7s to materialise, and with a FIFO
        segment queue two links leave a gap of about one segment. The last
        segment to land sets the file to the server's length, which is what the
        size check at completion reads.
        """
        parent = Path(path).parent
        parent.mkdir(parents=True, exist_ok=True)
        # A continued download only needs room for what is still missing, or
        # restarting a 100 GB file that is 90% done would be refused on the
        # volume that has been holding its 90 GB all along.
        still_needed = max(0, int(size) - int(already_on_disk))
        if still_needed:
            free = shutil.disk_usage(parent).free
            if free < still_needed:
                raise OSError(
                    f"Not enough free space on {parent}: this file still "
                    f"needs {still_needed / 1e9:.1f} GB and the volume has "
                    f"{free / 1e9:.1f} GB free")
        # Touch, never truncate: on a continued download the bytes already in
        # this file are the reason there is a record to continue from.
        Path(path).touch()

    def _open_part_file(self, task: DownloadTask):
        """Open the shared write handle a download writes through.

        run() does this as part of setting the task up; anything assembling a
        task by hand (the in-memory harnesses in the tests) has to do the same,
        or there is nothing for _write_at to write through.
        """
        if not hasattr(task, "_file_lock"):
            task._file_lock = threading.Lock()
        if getattr(task, "_file", None) is None:
            task._file = open(task.write_path, "r+b")
        return task._file

    def _write_at(self, task: DownloadTask, offset: int, data: bytes):
        """Write one chunk of a segment at an absolute offset.

        Every link writes into the same .part file. They used to each open
        their own handle per segment, which is not merely wasteful: on Windows
        a close() on a path another thread still has open can block
        indefinitely. Reproduced with two links on a 1 MiB file — the download
        froze at the second pair of segments with both workers parked inside
        f.close(), with no network or disk activity of any kind left. One
        long-lived handle per download removes the churn entirely.

        The seek and the write belong together now that the handle is shared,
        so they happen under one lock. They cover 64 KiB at a time, and a write
        measured 0.000s, so this serialises nothing measurable.
        """
        with task._file_lock:
            handle = task._file
            if handle is None:
                # Only reachable after the download ended and _close_file
                # already ran; re-opening would leave a handle over a file the
                # caller is about to delete or rename.
                raise TransientDownloadError("Output file is closed")
            handle.seek(offset)
            handle.write(data)

    def _close_file(self, task: DownloadTask):
        """Release the shared handle. Idempotent, and required before anything
        renames or deletes the file: Windows will not move an open one."""
        lock = getattr(task, "_file_lock", None)
        if lock is None:
            return
        with lock:
            handle, task._file = task._file, None
        if handle is None:
            return
        try:
            handle.flush()
        except Exception as e:
            logger.warning(f"Could not flush output file: {e}")
        try:
            handle.close()
        except Exception as e:
            logger.warning(f"Could not close output file: {e}")

    # ---------------------------------------------------------------- workers

    def _link_worker(self, task: DownloadTask, link: LinkStatus):
        """
        Worker thread for a single link. Pulls segments from the shared
        queue and downloads them. Pauses when _pause_event is set.

        When the queue is empty, the worker tries to steal the tail of a
        slow segment (Task 2.3) instead of exiting immediately.

        If the link goes DOWN the worker parks and waits for it to return
        instead of exiting, so a reconnect does not cost the download a link.
        """
        link_name = link.name

        while not task._cancel_event.is_set():
            if getattr(task, "_fatal_error", None):
                logger.info(f"Worker {link_name}: download already failed, exiting")
                self._set_link_state(task, link_name, LINK_STOPPED)
                return

            # Wait if paused
            if task._pause_event.is_set():
                task._cancel_event.wait(0.5)
                continue

            # Wait if our link is down (only meaningful with a health monitor)
            if self.health_monitor and not self._link_is_usable(task, link_name):
                if self._link_released_by_user(link_name):
                    # Left the pool on purpose, to keep the bandwidth for
                    # something else. Parking would wait 120 s for a reconnect
                    # that is not coming, and say the link had failed. Ticking
                    # it again re-adopts this worker within a poll interval.
                    logger.info(f"Worker {link_name}: released for other apps, "
                                f"stopping")
                    self._set_link_state(task, link_name, LINK_STOPPED)
                    return
                logger.warning(f"Worker {link_name}: link is down, parking")
                self._set_link_state(task, link_name, LINK_PARKED)
                if not self._wait_for_link(task, link_name):
                    self._set_link_state(task, link_name, LINK_STOPPED)
                    return
                logger.info(f"Worker {link_name}: link is back, resuming")
                self._set_link_state(task, link_name, LINK_IDLE)
                continue

            # Resolve the NIC IP every iteration: after a reconnect the adapter
            # can come back with a different address.
            nic_ip = self._find_nic_ip(link_name)
            if not nic_ip:
                self._set_link_state(task, link_name, LINK_PARKED)
                if not self._wait_for_link(task, link_name):
                    logger.error(f"Could not find NIC IP for {link_name}")
                    self._set_link_state(task, link_name, LINK_STOPPED)
                    return
                self._set_link_state(task, link_name, LINK_IDLE)
                continue

            # Pull next segment from queue (blocking with timeout so we can
            # attempt work-stealing while idle)
            try:
                segment = task._segment_queue.get(timeout=self.idle_poll_interval)
            except queue.Empty:
                if self._try_steal_segment(task):
                    continue  # victim will push the stolen remainder onto the queue
                self._set_link_state(task, link_name, LINK_IDLE)
                with self._lock:
                    still_active = any(
                        c.status in ("downloading", "retrying", "pending")
                        for c in task.chunks
                    )
                if not still_active:
                    logger.info(f"Worker {link.name}: no more work, exiting")
                    self._set_link_state(task, link_name, LINK_DONE)
                    return
                continue  # something's still in flight elsewhere; keep polling

            # Paused while we were waiting for a segment — hand it straight back
            if task._pause_event.is_set() or task._cancel_event.is_set():
                task._segment_queue.put(segment)
                continue

            # Assign this segment to this link and clear any stale steal state
            with self._lock:
                segment.link_name = link.name
                segment.steal_claimed = False
                segment.steal_requested_at = None
            self._set_link_state(task, link_name, LINK_DOWNLOADING)

            # Download the segment
            self._download_segment(task, segment, nic_ip, link)

    def _download_segment(self, task: DownloadTask, segment: DownloadChunk,
                          nic_ip: str, link: LinkStatus):
        """Download a single segment on a specific link with streaming to disk."""
        attempts = max(1, int(segment.max_retries or 1))
        attempt = 0
        while attempt < attempts and not task._cancel_event.is_set():
            attempt += 1
            segment.status = "downloading" if attempt == 1 else "retrying"
            segment.retry_count = attempt - 1
            logger.info(f"Downloading segment {segment.start_byte}-{segment.end_byte} "
                       f"via {link.name} ({nic_ip}) [attempt {attempt}]")

            session = None
            resp = None
            try:
                session = _make_session(nic_ip)

                # Track session for prompt cancellation
                with self._lock:
                    if not hasattr(task, '_active_sessions'):
                        task._active_sessions = []
                    task._active_sessions.append(session)

                resp = session.get(
                    task.url,
                    timeout=(10, 60),
                    headers={"Range": f"bytes={segment.start_byte}-{segment.end_byte}"},
                    stream=True,
                )
                resp.raise_for_status()

                # Verify server honored Range request for multi-segment downloads
                if len(task.chunks) > 1 and resp.status_code != 206:
                    raise PermanentDownloadError(
                        f"Expected 206 Partial Content, got {resp.status_code}"
                    )

                downloaded = 0
                pending = 0
                # Bytes already reported for this range, by this or an earlier
                # attempt. Capping at segment.size means a retry that refetches
                # a discarded prefix cannot bill the link twice.
                segment._credited_bytes = getattr(segment, "_credited_bytes", 0)

                stolen_break = False
                paused_break = False
                for body_chunk in resp.iter_content(chunk_size=65536):
                    if task._cancel_event.is_set():
                        break
                    self._write_at(task, segment.start_byte + downloaded, body_chunk)
                    downloaded += len(body_chunk)
                    segment.downloaded_bytes = downloaded
                    task._last_byte_ts = time.time()

                    # Report as it happens. Whoever is watching needs to see
                    # this link move, and see it stop, within a UI tick.
                    pending += len(body_chunk)
                    if pending >= LINK_BYTE_CREDIT:
                        self._bill_bytes(task, link.name, segment, pending)
                        pending = 0

                    # Mid-stream steal check: an idle worker asked us to stop
                    # early so it can take the tail of this segment
                    if (segment.steal_requested_at is not None
                            and downloaded >= segment.steal_requested_at
                            and downloaded < segment.size):
                        stolen_break = True
                        break

                    # Pause check: keep what we wrote, hand the rest back
                    if task._pause_event.is_set():
                        paused_break = True
                        break

                # Release the streamed response (its connection goes back to
                # the pool) whatever ended the loop: last byte, steal or pause.
                try:
                    resp.close()
                except Exception:
                    pass
                resp = None

                # Remove session from active list
                self._drop_session(task, session)
                session = None

                # Whatever sits under the credit threshold: those bytes are on
                # disk, so the link gets them whether the segment finished, was
                # stolen, or was cut short by a pause.
                if pending:
                    self._bill_bytes(task, link.name, segment, pending)
                    pending = 0

                if task._cancel_event.is_set():
                    segment.status = "cancelled"
                    return

                # Stolen: shrink this segment to what we actually wrote and
                # return the remainder to the shared pool
                if stolen_break:
                    self._split_and_requeue(task, segment, downloaded, link)
                    return

                # Paused: same trick — the written prefix counts, the tail
                # goes back to the pool for whoever resumes.
                if paused_break:
                    if downloaded > 0:
                        self._split_and_requeue(task, segment, downloaded, link,
                                                reason="paused")
                    else:
                        self._requeue_segment(task, segment, "paused", reset=False)
                    return

                # Verify exact byte count
                if downloaded == segment.size:
                    segment.status = "complete"
                    logger.info(f"Segment {segment.start_byte}-{segment.end_byte} complete "
                               f"({downloaded} bytes via {link.name})")

                    self._complete_segment_on_link(task, link.name, segment)

                    if self._on_chunk_complete:
                        self._on_chunk_complete(segment)
                    return

                raise TransientDownloadError(
                    f"Segment incomplete: got {downloaded}/{segment.size} bytes"
                )

            except Exception as e:
                if resp is not None:
                    # A streamed response left half-read holds its connection;
                    # on a steal or cancel path that is a socket nobody wants.
                    try:
                        resp.close()
                    except Exception:
                        pass
                if session:
                    self._drop_session(task, session)
                    try:
                        session.close()
                    except Exception:
                        pass

                if task._cancel_event.is_set():
                    segment.status = "cancelled"
                    return

                kind = classify_error(e)
                logger.error(f"Segment {segment.start_byte}-{segment.end_byte} "
                             f"failed on {link.name} ({kind}, attempt "
                             f"{attempt}/{attempts}): {e}")

                if kind == "permanent":
                    # No point trying this file on any other link either
                    with self._lock:
                        if not task._fatal_error:
                            task._fatal_error = str(e)
                    segment.status = "failed"
                    return

                if self.health_monitor and not self._link_is_usable(task, link.name):
                    # Our link is the problem — stop hammering it and let the
                    # worker park until it comes back.
                    self._requeue_segment(task, segment, f"link {link.name} went down")
                    return

                if attempt < attempts:
                    # Interruptible: Cancel must not wait out the backoff
                    task._cancel_event.wait(min(2 ** attempt, RETRY_BACKOFF_CAP))

        # Retries exhausted on this link — hand off, or give up for good
        if not task._cancel_event.is_set():
            self._requeue_segment(task, segment, f"failed on {link.name}")

    # ---------------------------------------------------------------- helpers

    def _drop_session(self, task: DownloadTask, session):
        """Remove a session from the active list (called under the lock)."""
        with self._lock:
            if hasattr(task, '_active_sessions') and session in task._active_sessions:
                task._active_sessions.remove(session)

    def _new_link_stats(self) -> Dict:
        return {
            "bytes_downloaded": 0,
            "segments_completed": 0,
            "current_speed": 0,
            "last_speed_time": time.time(),
            "last_speed_bytes": 0,
            "state": LINK_STARTING,
            "last_byte_ts": 0.0,
        }

    def _ensure_link_stats(self, task: DownloadTask, link_name: str) -> Dict:
        """Stats row for a link, created if this download has not seen it.

        A NIC can become usable after the download started, and its worker is
        adopted mid-flight; without a row here its bytes would be credited to
        nothing and the link would never appear in the panel.
        """
        stats = getattr(task, "_link_stats", None)
        if stats is None:
            return {}
        row = stats.get(link_name)
        if row is None:
            row = self._new_link_stats()
            stats[link_name] = row
        return row

    def _set_link_state(self, task: DownloadTask, link_name: str, state: str):
        """Publish what this download's worker for a link is doing."""
        with self._lock:
            stats = self._ensure_link_stats(task, link_name)
            if stats:
                stats["state"] = state

    def _credit_bytes(self, task: DownloadTask, link_name: str, nbytes: int):
        """Report bytes as they arrive, not when a segment finishes.

        A whole segment on a slow link is minutes, and a link that has
        been dead for a minute kept showing the speed it had when it died. The
        worker flushes every LINK_BYTE_CREDIT bytes, so what a viewer reads is
        current, and the timestamp tells it how current.
        """
        if nbytes <= 0:
            return
        with self._lock:
            stats = self._ensure_link_stats(task, link_name)
            if not stats:
                return
            stats["bytes_downloaded"] += nbytes
            stats["last_byte_ts"] = time.time()
            self._recompute_link_speed(stats)

    def _bill_bytes(self, task: DownloadTask, link_name: str,
                    segment: DownloadChunk, nbytes: int):
        """Credit a link for bytes, but never more than the range still owes.

        A retry refetches from the start of the segment, so the same territory
        can pass through two links. It really was pulled twice; it must only be
        counted once, or per-link bytes drift above the file's own progress.
        """
        credited = getattr(segment, "_credited_bytes", 0)
        billed = min(nbytes, max(0, segment.size - credited))
        if billed:
            segment._credited_bytes = credited + billed
            self._credit_bytes(task, link_name, billed)

    @staticmethod
    def _recompute_link_speed(stats: Dict):
        """Roll the link's speed forward, no more often than per second.

        The value is bytes over the span since it was last stated, so the
        floor is what keeps a burst of credits from reading as three digits.
        A link that stops crediting keeps its last speed; the panel is what
        decides that a link which has gone quiet is no longer moving.
        """
        now = time.time()
        dt = now - stats["last_speed_time"]
        if dt >= LINK_SPEED_WINDOW:
            stats["current_speed"] = (
                (stats["bytes_downloaded"] - stats["last_speed_bytes"]) / dt
            )
            stats["last_speed_time"] = now
            stats["last_speed_bytes"] = stats["bytes_downloaded"]

    def _complete_segment_on_link(self, task: DownloadTask, link_name: str,
                                  segment: DownloadChunk):
        """Record a finished segment and credit whatever the byte flushes
        did not cover (the last partial megabyte, or a remainder this link
        fetched after another one was cut off)."""
        with self._lock:
            stats = self._ensure_link_stats(task, link_name)
            if not stats:
                return
            credited = getattr(segment, "_credited_bytes", 0)
            stats["bytes_downloaded"] += max(0, segment.size - credited)
            stats["segments_completed"] += 1
            stats["state"] = LINK_DOWNLOADING
            stats["last_byte_ts"] = time.time()
            self._recompute_link_speed(stats)

    def _requeue_segment(self, task: DownloadTask, segment: DownloadChunk,
                         reason: str, reset: bool = True) -> bool:
        """Return a segment to the shared pool, or fail it for good.

        A segment only gets MAX_SEGMENT_CYCLES hand-offs. Without this cap a
        permanently failing segment circulates forever and the task never
        reaches a terminal state.
        """
        with self._lock:
            segment.requeue_count += 1
            give_up = segment.requeue_count > self.max_segment_cycles
            if not give_up:
                segment.status = "pending"
                if reset:
                    segment.downloaded_bytes = 0
                    segment.steal_requested_at = None
                    segment.steal_claimed = False

        if give_up:
            segment.status = "failed"
            logger.error(f"Segment {segment.start_byte}-{segment.end_byte} failed "
                         f"after {segment.requeue_count} attempts ({reason})")
            return False

        task._segment_queue.put(segment)
        logger.warning(f"Segment {segment.start_byte}-{segment.end_byte} requeued "
                       f"for another link ({reason})")
        return True

    def _link_is_usable(self, task: DownloadTask, link_name: str) -> bool:
        """Whether the health monitor still considers this link usable."""
        if not self.health_monitor:
            return True
        try:
            status = self.health_monitor.get_links().get(link_name)
        except Exception as e:
            logger.warning(f"Could not read health state for {link_name}: {e}")
            return True
        return bool(status and status.is_usable)

    def _link_released_by_user(self, link_name: str) -> bool:
        """Whether the hand on the keyboard took this link out of the pool.

        A dead link and a released link are the same to the engine — no more
        work on either — but only one of them is worth waiting two minutes for.
        """
        if not self.health_monitor:
            return False
        try:
            status = self.health_monitor.get_links().get(link_name)
        except Exception as e:
            logger.warning(f"Could not read link state for {link_name}: {e}")
            return False
        return bool(status and status.user_disabled)

    def _wait_for_link(self, task: DownloadTask, link_name: str) -> bool:
        """Park a worker until its link is usable again.

        Returns True when the link came back (the caller must re-resolve its
        IP), False when the download was cancelled or the link stayed dead
        past the reconnect patience window.
        """
        deadline = None
        while not task._cancel_event.is_set():
            if task._pause_event.is_set():
                task._cancel_event.wait(LINK_POLL_INTERVAL)
                continue
            if self._link_is_usable(task, link_name) and self._find_nic_ip(link_name):
                return True
            now = time.time()
            if deadline is None:
                deadline = now + self.reconnect_patience
                logger.warning(f"Link {link_name} unavailable — waiting up to "
                               f"{self.reconnect_patience:.0f}s for it to return")
            if now >= deadline:
                logger.error(f"Link {link_name} did not return within "
                             f"{self.reconnect_patience:.0f}s")
                return False
            task._cancel_event.wait(LINK_POLL_INTERVAL)
        return False

    def _try_steal_segment(self, task: DownloadTask) -> bool:
        """
        Look for an in-progress segment with the most remaining bytes and
        request that its owner stop early, freeing the tail for an idle worker.
        Returns True if a steal was requested (caller should loop and wait),
        False if nothing was worth stealing right now.
        """
        with self._lock:
            candidates = [c for c in task.chunks
                          if c.status == "downloading" and not c.steal_claimed]
            if not candidates:
                return False
            victim = max(candidates, key=lambda c: c.size - c.downloaded_bytes)
            remaining = victim.size - victim.downloaded_bytes
            if remaining < self.min_steal_remaining:
                return False
            cutoff = victim.downloaded_bytes + self.steal_safety_margin
            if victim.size - cutoff < self.min_split_remainder:
                return False
            victim.steal_claimed = True
            victim.steal_requested_at = cutoff
            logger.info(f"Requesting steal from segment "
                        f"{victim.start_byte}-{victim.end_byte} "
                        f"(currently {victim.downloaded_bytes}/{victim.size} bytes in)")
            return True

    def _split_and_requeue(self, task: DownloadTask, segment: DownloadChunk,
                           downloaded: int, link: LinkStatus, reason: str = "steal"):
        """
        Victim side of a steal (or a mid-segment pause): shrink the segment in
        place to the bytes that were actually written (it counts as complete),
        then push the remainder back onto the shared queue for another worker.
        """
        remainder = None
        with self._lock:
            actual_end = segment.start_byte + downloaded - 1
            remainder_start = actual_end + 1
            remainder_end = segment.end_byte

            # Shrink the victim in place — it "completes" its actually-downloaded portion
            segment.end_byte = actual_end
            segment.status = "complete"
            segment.steal_requested_at = None
            segment.steal_claimed = False

            remainder = DownloadChunk(
                start_byte=remainder_start,
                end_byte=remainder_end,
                max_retries=self.max_retries,
                requeue_count=segment.requeue_count,
            )
            task.chunks.append(remainder)

        # The bytes were already billed as they arrived; this only records the
        # completed (now shrunk) segment against the link.
        self._complete_segment_on_link(task, link.name, segment)

        task._segment_queue.put(remainder)
        logger.info(f"{'Steal' if reason == 'steal' else 'Pause'} complete: "
                    f"{link.name} kept {segment.start_byte}-{actual_end} "
                    f"({downloaded} bytes), remainder {remainder_start}-{remainder_end} "
                    f"({remainder_end - remainder_start + 1} bytes) returned to pool")

        if self._on_chunk_complete:
            try:
                self._on_chunk_complete(segment)
            except Exception as e:
                logger.error(f"Chunk-complete callback error: {e}")

    def _find_nic_ip(self, link_name: str) -> Optional[str]:
        """Find the IP address for a named link."""
        if self.health_monitor:
            links = self.health_monitor.get_links()
            for link in links.values():
                if link.name == link_name:
                    return link.ip_address
        return None

    def _finalize_file(self, task: DownloadTask):
        """Move the .part sidecar onto the real destination."""
        part = getattr(task, '_part_path', None)
        if not part or part == task.save_path or not os.path.exists(part):
            return
        # Windows will not rename a file this process still has open, and the
        # download's bytes go through one shared handle.
        self._close_file(task)
        os.replace(part, task.save_path)
        task._finalized = True
        logger.info(f"Saved: {task.save_path}")

    def _fail(self, task: DownloadTask, message: str):
        """Mark the task failed (terminal) and report the reason once."""
        if task.status in ("failed", "cancelled", "complete"):
            return
        task.status = "failed"
        task.end_time = time.time()
        # Terminal means the workers have nothing left to do — including any
        # that are parked waiting for a link to come back.
        task._cancel_event.set()
        # A failure is not the end of the file: what was downloaded is written
        # down and kept, so starting the same URL again continues instead of
        # paying for a lost connection all over again.
        self.flush_progress(task, force=True)
        self._close_file(task)
        logger.error(f"Download failed: {message}")
        self._fire(self._on_error, task, message)

    def _fire(self, callback, *args):
        """Invoke a callback, never letting it break the engine loop."""
        if not callback:
            return
        try:
            callback(*args)
        except Exception as e:
            logger.error(f"Callback {getattr(callback, '__name__', callback)} error: {e}")

    # ---------------------------------------------------------------- tracker

    def _adopt_returning_links(self, task: DownloadTask,
                               usable: Optional[List[LinkStatus]] = None):
        """Give a worker to any usable link that no longer has a live one.

        This is what makes a reconnect count: capacity that comes back in the
        middle of a download is put to work instead of being ignored until the
        next download.
        """
        workers = getattr(task, "_workers", None)
        if workers is None or not self.health_monitor:
            return
        if usable is None:
            try:
                usable = self.health_monitor.get_usable_links()
            except Exception as e:
                logger.warning(f"Link adoption check failed: {e}")
                return
        for link in usable:
            worker = workers.get(link.name)
            if worker is not None and worker.is_alive():
                continue
            if getattr(task, "_fatal_error", None) or task._cancel_event.is_set():
                return
            logger.info(f"Adopting link {link.name} ({link.ip_address}) mid-download")
            self._spawn_worker(task, link)

    def _track_progress(self, task: DownloadTask, links: List[LinkStatus]):
        """Track overall download progress and detect completion/failure."""
        check_interval = 0.5

        while not task._cancel_event.is_set():
            time.sleep(check_interval)
            now = time.time()

            usable = None
            if self.health_monitor:
                try:
                    usable = self.health_monitor.get_usable_links()
                except Exception as e:
                    logger.warning(f"Could not read link health: {e}")
                if usable:
                    task._last_usable_ts = now
            self._adopt_returning_links(task, usable)

            with self._lock:
                task.total_downloaded = sum(
                    chunk.downloaded_bytes for chunk in task.chunks
                    if chunk.status == "complete"
                )

                elapsed = task.elapsed_time
                if elapsed > 0:
                    # Bytes carried over from an earlier run were not fetched
                    # during this elapsed time. Counting them would report a
                    # resumed download as having moved at its own size.
                    fetched = (task.total_downloaded
                               - getattr(task, "_resumed_bytes", 0))
                    task.combined_throughput = max(0.0, fetched) / elapsed

                complete_count = sum(1 for c in task.chunks if c.is_complete)
                failed_count = sum(1 for c in task.chunks if c.is_failed)
                cancelled_count = sum(1 for c in task.chunks if c.status == "cancelled")
                total_chunks = len(task.chunks)

                fatal = getattr(task, "_fatal_error", None)

                # All segments complete
                if complete_count == total_chunks:
                    # Flush and release the shared handle: Windows will not
                    # rename a file it still has open.
                    self._close_file(task)
                    # Final size verification
                    actual_size = os.path.getsize(task.write_path)
                    if actual_size != task.total_size:
                        logger.error(
                            f"Size mismatch: expected {task.total_size}, got {actual_size}"
                        )
                        self._fail(task, f"Incomplete: {actual_size}/{task.total_size}")
                        return

                    self._finalize_file(task)
                    self._retire_record(task)
                    task.status = "complete"
                    task.end_time = time.time()
                    task._cancel_event.set()   # release parked/idle workers
                    logger.info(f"Download complete: {task.save_path}")
                    self._fire(self._on_complete, task)
                    return

                # A permanent server error: stop everything and report it
                if fatal:
                    for chunk in task.chunks:
                        if chunk.status in ("pending", "downloading", "retrying"):
                            chunk.status = "failed"
                    self._fail(task, fatal)
                    return

                # All done (complete + failed)
                if complete_count + failed_count == total_chunks:
                    if failed_count > 0:
                        self._fail(task, f"{failed_count} segments could not complete")
                    return

                # All cancelled
                if cancelled_count + failed_count == total_chunks:
                    task.status = "cancelled"
                    task.end_time = time.time()
                    self._close_file(task)
                    self._fire(self._on_cancelled, task)
                    return

                # Paused — workers are waiting, so absence of progress is normal
                if task.status != "paused":
                    if now - getattr(task, "_last_byte_ts", now) > self.stall_timeout:
                        self._fail(task, f"No progress for "
                                         f"{self.stall_timeout:.0f}s — aborting")
                        return
                    if (self.health_monitor and
                            now - getattr(task, "_last_usable_ts", now) > self.reconnect_patience):
                        self._fail(task, "All network connections were lost")
                        return

                    # All workers gone but work remains
                    worker_threads = [t for t in task._threads if "worker-" in t.name]
                    if (worker_threads and
                        all(not t.is_alive() for t in worker_threads) and
                        not task._segment_queue.empty()):
                        self._fail(task, "All links failed — no workers remain")
                        return

            # Durable progress: written when segments have finished since the
            # last write, and not more often than every flush interval. However
            # a download ends — closed, killed, or outlived by its links — it
            # is now only as out of date as that write.
            if (complete_count != getattr(task, "_progress_count", -1)
                    and now - getattr(task, "_progress_written", 0.0)
                    >= FLUSH_INTERVAL):
                self._schedule_progress_flush(task)

            if self._on_progress:
                try:
                    self._on_progress(task)
                except Exception as e:
                    logger.error(f"Progress callback error: {e}")


def test_downloader():
    """Test the parallel downloader."""
    print("=" * 60)
    print("LinkFusion - Parallel Downloader Test")
    print("=" * 60)

    monitor = HealthMonitor()
    monitor.discover_and_init()

    downloader = ParallelDownloader(health_monitor=monitor)

    def on_progress(t):
        bar_len = 40
        filled = int(bar_len * t.progress)
        bar = '\u2588' * filled + '\u2591' * (bar_len - filled)
        throughput = f"{t.combined_throughput / 1024 / 1024:.2f} MB/s"
        eta = f"{t.eta:.0f}s" if t.eta > 0 else "--"
        print(f"\r[{bar}] {t.progress*100:.1f}% | {throughput} | ETA: {eta}", end="", flush=True)

    def on_complete(t):
        print(f"\n\nDownload complete!")
        print(f"  File: {t.save_path}")
        print(f"  Size: {t.total_size / 1024 / 1024:.2f} MB")
        print(f"  Time: {t.elapsed_time:.1f}s")
        print(f"  Avg Speed: {t.combined_throughput / 1024 / 1024:.2f} MB/s")
        print(f"  Segments: {len(t.chunks)}")

        # Per-link stats
        if hasattr(t, '_link_stats'):
            print("  Per-link breakdown:")
            for name, stats in t._link_stats.items():
                mb = stats["bytes_downloaded"] / 1024 / 1024
                segs = stats["segments_completed"]
                print(f"    {name}: {mb:.1f} MB ({segs} segments)")

    def on_error(t, error):
        print(f"\n\nDownload failed: {error}")

    downloader.on_progress(on_progress)
    downloader.on_complete(on_complete)
    downloader.on_error(on_error)

    # Count work-steal events from the logs (Task 4.2)
    steal_events = {"requesting": 0, "complete": 0}
    class _StealCounter(logging.Handler):
        def emit(self, record):
            msg = record.getMessage()
            if "Requesting steal" in msg:
                steal_events["requesting"] += 1
            elif "Steal complete" in msg:
                steal_events["complete"] += 1
    _counter = _StealCounter()
    logging.getLogger(__name__).addHandler(_counter)

    # 20MB: large enough for live work-stealing to have room to trigger
    test_url = "https://speed.cloudflare.com/__down?bytes=20971520"
    save_path = os.path.join(tempfile.gettempdir(), "linkfusion_download_test.bin")

    print(f"\nDownloading: {test_url}")
    print(f"Saving to: {save_path}\n")

    task = downloader.create_task(test_url, save_path)
    downloader.run(task)

    while hasattr(task, '_threads') and any(t.is_alive() for t in task._threads):
        time.sleep(0.5)

    logging.getLogger(__name__).removeHandler(_counter)
    print(f"\nWork-stealing: {steal_events['requesting']} steal requests, "
          f"{steal_events['complete']} steals completed")

    if os.path.exists(save_path):
        os.remove(save_path)
        print("\nTest file cleaned up.")

    print("\n" + "=" * 60)
    print("Downloader test complete")
    print("=" * 60)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    test_downloader()
