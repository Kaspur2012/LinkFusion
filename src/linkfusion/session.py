"""Remembering a download across a restart.

Two files, because they answer different questions:

    <destination>.linkfusion.state   next to the bytes: which ranges are on disk
    queue.json                       in the app-data folder: what the queue held

The split is deliberate. The progress sidecar travels with the file it
describes, so moving a half-finished download to another disk still means
something, and deleting the download deletes its record. The queue is a
property of the application, not of any one file, and cannot be rediscovered by
scanning every volume the machine has.

Nothing here is allowed to break a download: every read and write swallows its
IO error and logs it. A progress file that cannot be written costs the user
their place in the file after a crash, which is bad; an exception escaping into
the download loop loses the download itself, which is worse.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
import time
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

# Suffix of the file bytes are written to while a download runs, and of the
# record that says which parts of it are finished. Both live beside the
# destination and both are gone once the download is.
#
# PART_SUFFIX is re-exported by linkfusion.downloader, which has always owned
# the name; it lives here so the two sidecars are named in one place.
PART_SUFFIX = ".linkfusion.part"
STATE_SUFFIX = ".linkfusion.state"

# Bumped only when the layout changes incompatibly. A record from a newer build
# is ignored rather than guessed at, which means the download starts over
# instead of writing bytes into ranges it does not understand.
STATE_VERSION = 1

QUEUE_FILENAME = "queue.json"
SETTINGS_FILENAME = "settings.json"

# How often a running download is allowed to rewrite its progress record, and
# how often the panel may rewrite the queue. Both are display state plus a
# resume position: losing five seconds of segments is the worst case.
FLUSH_INTERVAL = 5.0

APP_DIR_NAME = "LinkFusion"


def app_data_dir() -> str:
    """Where LinkFusion keeps its own state.

    The same folder as the log file. Falls back to the temp directory so a
    machine with a redirected or unwritable LOCALAPPDATA still opens.
    """
    base = os.environ.get("LOCALAPPDATA") or tempfile.gettempdir()
    folder = os.path.join(base, APP_DIR_NAME)
    try:
        os.makedirs(folder, exist_ok=True)
    except OSError:
        return tempfile.gettempdir()
    return folder


def part_path_for(save_path: str) -> str:
    return save_path + PART_SUFFIX


def state_path_for(save_path: str) -> str:
    return save_path + STATE_SUFFIX


# ------------------------------------------------------------------ ranges

Ranges = List[Tuple[int, int]]


def merge_ranges(ranges: Iterable[Sequence[int]]) -> Ranges:
    """Sort inclusive [start, end] pairs and join the touching ones.

    The merged form is what gets written: a download that completed its first
    forty segments in order is one pair, not forty, so the record stays a few
    hundred bytes however long the file is.
    """
    ordered = sorted((int(a), int(b)) for a, b in ranges if int(b) >= int(a) >= 0)
    merged: Ranges = []
    for start, end in ordered:
        if merged and start <= merged[-1][1] + 1:
            if end > merged[-1][1]:
                merged[-1] = (merged[-1][0], end)
            continue
        merged.append((start, end))
    return merged


def ranges_bytes(ranges: Sequence[Sequence[int]]) -> int:
    return sum(int(end) - int(start) + 1 for start, end in ranges if end >= start)


def ranges_cover(ranges: Sequence[Sequence[int]], start: int, end: int) -> bool:
    """Whether [start, end] lies entirely inside one recorded range.

    Entirely inside one, not merely covered in total: ranges are the pieces a
    server answered for a single Range request, and two halves fetched by two
    different links at two different times are two pieces of evidence, not
    proof that the seam was ever written.
    """
    for r_start, r_end in ranges:
        if r_start <= start and end <= r_end:
            return True
    return False


# ------------------------------------------------------------------- record


class DownloadRecord:
    """What one download had already put on disk, and what it was fetched from.

    The ranges are byte spans a worker downloaded to completion and wrote at
    their offset — the same thing the engine marks a segment 'complete' on, so
    a stolen tail or a mid-segment pause is recorded as two ranges and only the
    piece that was finished is ever trusted.
    """

    def __init__(self, url: str, save_path: str, total_size: int = 0,
                 segment_size: int = 0, etag: str = "", last_modified: str = "",
                 ranges: Iterable[Sequence[int]] = ()):
        self.url = url
        self.save_path = save_path
        self.total_size = int(total_size or 0)
        self.segment_size = int(segment_size or 0)
        self.etag = etag or ""
        self.last_modified = last_modified or ""
        self.ranges: Ranges = merge_ranges(ranges)
        self.updated = 0.0
        # Set once the progress has been thrown away with the file it
        # described. The lock is what makes that mean anything: the periodic
        # recorder can be mid-write when the last segment lands, and a flag
        # checked before the rename would let that rename put the record back
        # beside a finished file.
        self.retired = False
        self._write_lock = threading.Lock()

    # -------------------------------------------------------------- reading

    @property
    def completed_bytes(self) -> int:
        return ranges_bytes(self.ranges)

    @property
    def percent(self) -> float:
        if self.total_size <= 0:
            return 0.0
        return min(100.0, self.completed_bytes / self.total_size * 100)

    def covers(self, start: int, end: int) -> bool:
        return ranges_cover(self.ranges, start, end)

    def to_dict(self) -> Dict:
        return {
            "version": STATE_VERSION,
            "url": self.url,
            "save_path": self.save_path,
            "total_size": self.total_size,
            "segment_size": self.segment_size,
            "etag": self.etag,
            "last_modified": self.last_modified,
            "ranges": [[start, end] for start, end in self.ranges],
            "updated": self.updated,
        }

    @classmethod
    def from_dict(cls, data: Dict) -> Optional["DownloadRecord"]:
        """Build a record from parsed JSON, or None if it is not one we can use.

        A record we cannot read means no resume, which means a longer download.
        It never means a corrupt file: everything about what to fetch comes
        from the server, and this only decides what to skip.
        """
        if not isinstance(data, dict):
            return None
        try:
            version = int(data.get("version", 0))
        except (TypeError, ValueError):
            return None
        url = data.get("url")
        save_path = data.get("save_path")
        if version != STATE_VERSION or not url or not save_path:
            return None
        raw = data.get("ranges") or []
        if not isinstance(raw, list):
            return None
        pairs: List[Sequence[int]] = []
        for item in raw:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                return None
            try:
                pairs.append((int(item[0]), int(item[1])))
            except (TypeError, ValueError):
                return None
        return cls(
            url=str(url),
            save_path=str(save_path),
            total_size=data.get("total_size", 0),
            segment_size=data.get("segment_size", 0),
            etag=str(data.get("etag") or ""),
            last_modified=str(data.get("last_modified") or ""),
            ranges=pairs,
        )

    @classmethod
    def load_for(cls, save_path: str) -> Optional["DownloadRecord"]:
        """Read the record for a destination, or None if there is no usable one."""
        path = state_path_for(save_path)
        try:
            with open(path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            return None
        except OSError as e:
            logger.warning(f"Could not read download record {path}: {e}")
            return None
        except (ValueError, UnicodeDecodeError) as e:
            # Half-written by a power cut, say. Ignoring it restarts the
            # download; trusting it could skip bytes that were never fetched.
            logger.warning(f"Download record {path} is unreadable ({e}); "
                           f"this download will start over")
            return None
        record = cls.from_dict(data)
        if record is None:
            logger.warning(f"Download record {path} is not usable; "
                           f"this download will start over")
            return None
        return record

    # -------------------------------------------------------------- writing

    def write(self, ranges: Optional[Iterable[Sequence[int]]] = None,
              sync: bool = False) -> bool:
        """Record which ranges are on disk. Silent on failure; see the module.

        `sync` asks for the data to reach the platters before the record that
        claims it is there, which is the right order and the wrong price: on
        Windows, flushing a file other threads are writing does not merely slow
        them down — FlushFileBuffers waits for the file to go quiet while the
        writers wait on the flush, and a live download stops dead inside a
        segment. So it is off by default and asked for only where the writers
        have already been joined and the engine's handle is closed.

        That leaves one case unguarded, and it is worth naming rather than
        hiding: a hard power loss shortly after a flush can leave the record
        claiming a range the disk never got. Closing the app, a crash and an
        ordinary reboot all leave the OS cache intact, which is what a resumed
        download actually reads.
        """
        with self._write_lock:
            if self.retired:
                return False
            if ranges is not None:
                self.ranges = merge_ranges(ranges)
            path = state_path_for(self.save_path)
            self.updated = time.time()
            payload = self.to_dict()
            if sync:
                _sync_data(self.save_path)
            try:
                _atomic_write_json(path, payload)
            except OSError as e:
                logger.warning(f"Could not write download record {path}: {e}")
                return False
            return True

    def discard(self):
        """Forget the progress (the download finished, or its file is gone).

        Under the same lock as a write, so a recorder that was already writing
        when the download finished has its file removed after it, not before.
        """
        with self._write_lock:
            self.retired = True
            path = state_path_for(self.save_path)
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
            except OSError as e:
                logger.warning(f"Could not remove download record {path}: {e}")

    # ------------------------------------------------------------ validation

    def why_not_usable_for(self, url: str, total_size: int, headers: Dict,
                           part_size: int) -> Optional[str]:
        """Reason this progress must not be reused, or None if it may.

        The check is against the server's answer for the same URL, not against
        the file on disk: a model repository will happily replace a file under
        the same name, and the bytes already downloaded would then be bytes of
        a different file spliced into the new one. Size alone catches most of
        that; the validator catches the rest.
        """
        headers = headers or {}
        # Header names arrive however the server chose to spell them; the HEAD
        # helper hands over a plain dict, so matching has to be case-blind.
        lowered = {str(k).lower(): str(v) for k, v in headers.items()
                   if k is not None and v is not None}
        live_etag = lowered.get("etag", "")
        live_modified = lowered.get("last-modified", "")

        if url != self.url:
            return ("the address to download from changed "
                    "(progress was saved for a different URL)")
        if total_size and self.total_size and total_size != self.total_size:
            return (f"the file on the server is now {total_size} bytes and the "
                    f"saved progress is for {self.total_size}")
        if self.etag and live_etag and self.etag != live_etag:
            return "the file on the server has changed since (different ETag)"
        if not (self.etag and live_etag):
            if self.last_modified and live_modified \
                    and self.last_modified != live_modified:
                return ("the file on the server has changed since "
                        "(different Last-Modified)")
        if self.ranges:
            if part_size <= 0:
                return ("there is no partial file left to continue from "
                        f"({self.completed_bytes} bytes of progress were saved)")
            needed = max(end for _, end in self.ranges) + 1
            if part_size < needed:
                return (f"the partial file holds {part_size} bytes but the "
                        f"progress record needs {needed} to be intact")
        return None

    def describe(self) -> str:
        if not self.ranges:
            return "no progress yet"
        return (f"{self.completed_bytes} bytes "
                f"({self.percent:.1f}%) in {len(self.ranges)} piece(s)")


# ------------------------------------------------------------ atomic writes


def _atomic_write_json(path: str, payload: Dict):
    """Write JSON so a crash leaves either the old file or the new one.

    Rewriting in place was the risk: a failure halfway through a queue file
    would leave truncated JSON, and the next start would find no queue at all.
    """
    folder = os.path.dirname(path) or "."
    fd, tmp = tempfile.mkstemp(prefix=os.path.basename(path) + ".",
                               suffix=".tmp", dir=folder)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def _sync_data(save_path: str):
    """Push the *data* file's dirty pages out before its record is written.

    Call this only when nothing is writing that file. On Windows a flush and a
    writer on the same file hold each other up hard enough to look like a hung
    download, and measured here it is: two threads writing 256 KiB blocks and
    one thread calling os.fsync never finished the first flush.
    """
    data_path = part_path_for(save_path)
    try:
        # Opened for writing, not read-only: on Windows the flush wants a
        # handle with write access and answers a read one with a bad-file-
        # descriptor error, which would leave every record written unsynced.
        with open(data_path, "r+b") as handle:
            os.fsync(handle.fileno())
    except OSError as e:
        # No handle to sync (nothing written yet), or the volume says no. The
        # record may then be a few seconds ahead of the platters after a power
        # loss; a restart re-downloads what it should have skipped.
        logger.debug(f"Could not sync {data_path} before writing its record: {e}")


# ------------------------------------------------------------------- stores


class Store:
    """The application's own two files: the download list and the settings."""

    def __init__(self, folder: Optional[str] = None):
        self.folder = folder or app_data_dir()
        self._last_queue_write = 0.0

    @property
    def queue_path(self) -> str:
        return os.path.join(self.folder, QUEUE_FILENAME)

    @property
    def settings_path(self) -> str:
        return os.path.join(self.folder, SETTINGS_FILENAME)

    # ---------------------------------------------------------------- queue

    def load_queue(self) -> List[Dict]:
        """The saved queue, oldest problem first: a list of plain dicts.

        Anything wrong with the file means an empty queue. The queue is a
        convenience; the half-downloaded files and their records are still on
        disk, so re-adding a URL finds its progress.
        """
        try:
            with open(self.queue_path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            return []
        except OSError as e:
            logger.warning(f"Could not read {self.queue_path}: {e}")
            return []
        except (ValueError, UnicodeDecodeError) as e:
            logger.warning(f"Saved queue in {self.queue_path} is unreadable ({e})")
            return []
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return []
        return [item for item in items
                if isinstance(item, dict) and item.get("url") and item.get("save_path")]

    def save_queue(self, items: Sequence[Dict], force: bool = True) -> bool:
        """Write the queue. Throttled unless forced (see FLUSH_INTERVAL)."""
        now = time.time()
        if not force and now - self._last_queue_write < FLUSH_INTERVAL:
            return False
        self._last_queue_write = now
        try:
            _atomic_write_json(self.queue_path,
                               {"version": 1, "items": list(items)})
            return True
        except OSError as e:
            logger.warning(f"Could not save the queue to {self.queue_path}: {e}")
            return False

    # ------------------------------------------------------------- settings

    def load_settings(self) -> Dict:
        try:
            with open(self.settings_path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            return {}
        except OSError as e:
            logger.warning(f"Could not read {self.settings_path}: {e}")
            return {}
        except (ValueError, UnicodeDecodeError) as e:
            logger.warning(f"Saved settings in {self.settings_path} are "
                           f"unreadable ({e})")
            return {}
        return data if isinstance(data, dict) else {}

    def save_settings(self, values: Dict) -> bool:
        try:
            _atomic_write_json(self.settings_path, {"version": 1, **values})
            return True
        except OSError as e:
            logger.warning(f"Could not save settings to {self.settings_path}: {e}")
            return False

    def discard(self):
        """Forget the queue (Clear Queue): the files stay where they are."""
        try:
            os.remove(self.queue_path)
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning(f"Could not remove {self.queue_path}: {e}")
