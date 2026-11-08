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
"""

import os
import queue
import threading
import time
import logging
from typing import Dict, List, Optional, Callable
from pathlib import Path

import requests

from linkfusion.models import LinkStatus, DownloadChunk, DownloadTask
from linkfusion.nic import SocketBinder, _make_session
from linkfusion.health import HealthMonitor

logger = logging.getLogger(__name__)

# Default segment size: 16MB — small enough for good rebalancing,
# large enough to avoid excessive HTTP connection overhead
DEFAULT_SEGMENT_SIZE = 16 * 1024 * 1024

# Live work-stealing tunables
MIN_STEAL_REMAINING = 4 * 1024 * 1024     # don't steal unless victim has >=4MB left
STEAL_SAFETY_MARGIN = 512 * 1024          # buffer past current progress before cutoff
MIN_SPLIT_REMAINDER = 512 * 1024          # remainder segment must be worth creating
IDLE_POLL_INTERVAL = 0.5                  # seconds a worker blocks waiting for new/stolen work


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
                 idle_poll_interval: float = IDLE_POLL_INTERVAL):
        self.health_monitor = health_monitor
        self.max_retries = max_retries
        self.segment_size = segment_size
        self.min_steal_remaining = min_steal_remaining
        self.steal_safety_margin = steal_safety_margin
        self.min_split_remainder = min_split_remainder
        self.idle_poll_interval = idle_poll_interval
        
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
    
    def run(self, task: DownloadTask) -> DownloadTask:
        """
        Run a download task. Non-blocking — starts threads and returns.
        Uses work-queue: one worker thread per link, pulling segments.
        """
        task._cancel_event = threading.Event()
        task._pause_event = threading.Event()  # set() = paused
        task.status = "downloading"
        task.start_time = time.time()
        task._threads = []
        
        # Step 1: Get file info
        error = self._get_file_info(task)
        if error:
            task.status = "failed"
            if self._on_error:
                self._on_error(task, error)
            return task
        
        # Step 2: Get available links
        links = self._get_available_links()
        if not links:
            error = "No usable network interfaces available"
            task.status = "failed"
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
        
        # Step 4: Create shared segment queue
        task._segment_queue = queue.Queue()
        for seg in segments:
            task._segment_queue.put(seg)
        
        # Step 5: Per-link stats tracking (for GUI aggregate display)
        task._link_stats: Dict[str, Dict] = {}
        for link in links:
            task._link_stats[link.name] = {
                "bytes_downloaded": 0,
                "segments_completed": 0,
                "current_speed": 0,
                "last_speed_time": time.time(),
                "last_speed_bytes": 0,
            }
        
        logger.info(f"Starting download: {task.url}")
        logger.info(f"File size: {task.total_size} bytes")
        logger.info(f"Segments: {len(segments)}, Links: {len(links)}")
        
        # Step 6: Pre-allocate output file
        self._preallocate_file(task.save_path, task.total_size)
        
        # Step 7: Start one worker thread per LINK (not per segment)
        for link in links:
            t = threading.Thread(target=self._link_worker, args=(task, link), daemon=True)
            t.name = f"worker-{link.name}"
            t.start()
            task._threads.append(t)
        
        # Step 8: Start progress tracker
        tracker = threading.Thread(target=self._track_progress, args=(task, links), daemon=True)
        tracker.start()
        task._threads.append(tracker)
        
        return task
    
    def cancel(self, task: DownloadTask, delete_file: bool = True):
        """Cancel a running download and optionally delete the partial file."""
        if hasattr(task, '_cancel_event'):
            task._cancel_event.set()
        task.status = "cancelled"
        if hasattr(task, '_active_sessions'):
            for session in task._active_sessions:
                try:
                    session.close()
                except Exception:
                    pass
        
        # Wait for worker threads to close file handles (up to 5s)
        if hasattr(task, '_threads'):
            worker_threads = [t for t in task._threads if "worker-" in t.name]
            for t in worker_threads:
                t.join(timeout=5)
        
        # Auto-delete incomplete file
        if delete_file and task.save_path and os.path.exists(task.save_path):
            try:
                os.remove(task.save_path)
                logger.info(f"Cleaned up partial file: {task.save_path}")
            except Exception as e:
                logger.warning(f"Could not delete partial file: {e}")
        
        # Fire cancelled callback
        if self._on_cancelled:
            try:
                self._on_cancelled(task)
            except Exception as e:
                logger.error(f"Cancelled callback error: {e}")
    
    def pause(self, task: DownloadTask):
        """Pause a running download. Workers finish current segment, then wait."""
        if hasattr(task, '_pause_event'):
            task._pause_event.set()
            task.status = "paused"
            logger.info(f"Download paused: {task.url}")
    
    def resume(self, task: DownloadTask):
        """Resume a paused download. Requeue incomplete segments and restart workers."""
        if hasattr(task, '_pause_event'):
            task._pause_event.clear()
            task.status = "downloading"
            logger.info(f"Download resumed: {task.url}")
            
            # Requeue any in-progress segments so workers pick them up
            if hasattr(task, '_segment_queue'):
                for chunk in task.chunks:
                    if chunk.status in ("downloading", "retrying"):
                        chunk.status = "pending"
                        chunk.downloaded_bytes = 0
                        chunk.steal_requested_at = None
                        chunk.steal_claimed = False
                        try:
                            task._segment_queue.put(chunk)
                        except Exception:
                            pass
    
    def _get_file_info(self, task: DownloadTask) -> Optional[str]:
        """Get file size and Range support via HEAD request. Returns error or None."""
        links = self._get_available_links()
        if not links:
            return "No available links"
        
        best_link = max(links, key=lambda l: l.weight)
        
        try:
            result = SocketBinder.http_head_with_nic(
                best_link.ip_address, task.url, timeout=15
            )
            
            if result["status_code"] != 200:
                return f"Server returned status {result['status_code']}"
            
            task.total_size = result["content_length"]
            
            if not result["accept_ranges"]:
                logger.warning("Server does not support Range requests. "
                             "Falling back to single-link download.")
                task._supports_range = False
            else:
                task._supports_range = True
            
            if task.total_size == 0:
                return "File size is 0 or unknown"
            
            return None
        
        except Exception as e:
            return f"Failed to get file info: {e}"
    
    def _get_available_links(self) -> List[LinkStatus]:
        """Get available links for downloading."""
        if self.health_monitor:
            links = self.health_monitor.get_usable_links()
            if links:
                return links
        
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
        
        Each segment is segment_size bytes (default 16MB). A fast link finishes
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
    
    def _preallocate_file(self, path: str, size: int):
        """Pre-allocate file with correct size for parallel writing."""
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with open(path, 'wb') as f:
            f.seek(size - 1)
            f.write(b'\x00')
    
    def _link_worker(self, task: DownloadTask, link: LinkStatus):
        """
        Worker thread for a single link. Pulls segments from the shared
        queue and downloads them. Pauses when _pause_event is set.
        
        When the queue is empty, the worker tries to steal the tail of a
        slow segment (Task 2.3) instead of exiting immediately.
        """
        nic_ip = self._find_nic_ip(link.name)
        if not nic_ip:
            logger.error(f"Could not find NIC IP for {link.name}")
            return
        
        while not task._cancel_event.is_set():
            # Wait if paused
            if task._pause_event.is_set():
                time.sleep(0.5)
                continue
            
            # Pull next segment from queue (blocking with timeout so we can
            # attempt work-stealing while idle)
            try:
                segment = task._segment_queue.get(timeout=self.idle_poll_interval)
            except queue.Empty:
                if self._try_steal_segment(task):
                    continue  # victim will push the stolen remainder onto the queue
                with self._lock:
                    still_active = any(
                        c.status in ("downloading", "retrying", "pending")
                        for c in task.chunks
                    )
                if not still_active:
                    logger.info(f"Worker {link.name}: no more work, exiting")
                    return
                continue  # something's still in flight elsewhere; keep polling
            
            # Assign this segment to this link
            segment.link_name = link.name
            
            # Download the segment
            self._download_segment(task, segment, nic_ip, link)
    
    def _download_segment(self, task: DownloadTask, segment: DownloadChunk,
                          nic_ip: str, link: LinkStatus):
        """Download a single segment on a specific link with streaming to disk."""
        attempt = 0
        while attempt < segment.max_retries and not task._cancel_event.is_set():
            attempt += 1
            segment.status = "downloading" if attempt == 1 else "retrying"
            segment.retry_count = attempt - 1
            logger.info(f"Downloading segment {segment.start_byte}-{segment.end_byte} "
                       f"via {link.name} ({nic_ip}) [attempt {attempt}]")
            
            session = None
            f = None
            try:
                session = _make_session(nic_ip)
                
                # Track session for prompt cancellation
                with self._lock:
                    if not hasattr(task, '_active_sessions'):
                        task._active_sessions = []
                    task._active_sessions.append(session)
                
                resp = session.get(
                    task.url,
                    timeout=120,
                    headers={"Range": f"bytes={segment.start_byte}-{segment.end_byte}"},
                    stream=True,
                )
                resp.raise_for_status()
                
                # Verify server honored Range request for multi-segment downloads
                if len(task.chunks) > 1 and resp.status_code != 206:
                    raise ValueError(
                        f"Expected 206 Partial Content, got {resp.status_code}"
                    )
                
                # Open file handle and seek to segment offset
                f = open(task.save_path, 'r+b')
                f.seek(segment.start_byte)
                downloaded = 0
                
                stolen_break = False
                for body_chunk in resp.iter_content(chunk_size=65536):
                    if task._cancel_event.is_set():
                        break
                    f.write(body_chunk)
                    downloaded += len(body_chunk)
                    segment.downloaded_bytes = downloaded
                    
                    # Mid-stream steal check: an idle worker asked us to stop
                    # early so it can take the tail of this segment
                    if (segment.steal_requested_at is not None
                            and downloaded >= segment.steal_requested_at
                            and downloaded < segment.size):
                        stolen_break = True
                        break
                
                f.close()
                f = None
                
                # Remove session from active list
                with self._lock:
                    if session in task._active_sessions:
                        task._active_sessions.remove(session)
                session.close()
                
                if task._cancel_event.is_set():
                    segment.status = "cancelled"
                    return
                
                # Stolen: shrink this segment to what we actually wrote and
                # return the remainder to the shared pool
                if stolen_break:
                    self._split_and_requeue(task, segment, downloaded, link)
                    return
                
                # Verify exact byte count
                if downloaded == segment.size:
                    segment.status = "complete"
                    logger.info(f"Segment {segment.start_byte}-{segment.end_byte} complete "
                               f"({downloaded} bytes via {link.name})")
                    
                    # Update per-link stats
                    with self._lock:
                        stats = task._link_stats.get(link.name)
                        if stats:
                            stats["bytes_downloaded"] += downloaded
                            stats["segments_completed"] += 1
                            now = time.time()
                            dt = now - stats["last_speed_time"]
                            if dt > 0:
                                stats["current_speed"] = (
                                    (stats["bytes_downloaded"] - stats["last_speed_bytes"]) / dt
                                )
                                stats["last_speed_time"] = now
                                stats["last_speed_bytes"] = stats["bytes_downloaded"]
                    
                    if self._on_chunk_complete:
                        self._on_chunk_complete(segment)
                    return
                else:
                    logger.warning(
                        f"Segment incomplete: got {downloaded}/{segment.size} bytes"
                    )
            
            except Exception as e:
                if f:
                    try:
                        f.close()
                    except Exception:
                        pass
                if session:
                    with self._lock:
                        if hasattr(task, '_active_sessions') and session in task._active_sessions:
                            task._active_sessions.remove(session)
                    try:
                        session.close()
                    except Exception:
                        pass
                
                if task._cancel_event.is_set():
                    segment.status = "cancelled"
                    return
                
                logger.error(f"Segment download failed (attempt {attempt}): {e}")
                segment.status = "retrying"
                time.sleep(min(2 ** attempt, 10))
        
        # All retries exhausted — requeue for another link to try
        if not task._cancel_event.is_set():
            segment.status = "pending"
            segment.downloaded_bytes = 0
            segment.steal_requested_at = None
            segment.steal_claimed = False
            try:
                task._segment_queue.put(segment)
                logger.warning(f"Segment {segment.start_byte}-{segment.end_byte} "
                             f"failed on {link.name}, requeued for another link")
            except Exception:
                # Queue full or task ending — mark as failed
                segment.status = "failed"
                logger.error(f"Segment {segment.start_byte}-{segment.end_byte} "
                             f"could not be requeued")
    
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
                           downloaded: int, link: LinkStatus):
        """
        Victim side of a steal: shrink the segment in place to the bytes that
        were actually written (it counts as complete), then push the remainder
        back onto the shared queue for an idle worker to pick up.
        """
        with self._lock:
            actual_end = segment.start_byte + downloaded - 1
            remainder_start = actual_end + 1
            remainder_end = segment.end_byte
            
            # Shrink the victim in place — it "completes" its actually-downloaded portion
            segment.end_byte = actual_end
            segment.status = "complete"
            segment.steal_requested_at = None
            
            stats = task._link_stats.get(link.name)
            if stats:
                stats["bytes_downloaded"] += downloaded
                stats["segments_completed"] += 1
                now = time.time()
                dt = now - stats["last_speed_time"]
                if dt > 0:
                    stats["current_speed"] = (
                        (stats["bytes_downloaded"] - stats["last_speed_bytes"]) / dt
                    )
                    stats["last_speed_time"] = now
                    stats["last_speed_bytes"] = stats["bytes_downloaded"]
            
            remainder = DownloadChunk(
                start_byte=remainder_start,
                end_byte=remainder_end,
                max_retries=self.max_retries,
            )
            task.chunks.append(remainder)
        
        task._segment_queue.put(remainder)
        logger.info(f"Steal complete: {link.name} kept {segment.start_byte}-{actual_end} "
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
    
    def _track_progress(self, task: DownloadTask, links: List[LinkStatus]):
        """Track overall download progress and detect completion/failure."""
        check_interval = 0.5
        
        while not task._cancel_event.is_set():
            time.sleep(check_interval)
            
            with self._lock:
                task.total_downloaded = sum(
                    chunk.downloaded_bytes for chunk in task.chunks
                    if chunk.status == "complete"
                )
                
                elapsed = task.elapsed_time
                if elapsed > 0:
                    task.combined_throughput = task.total_downloaded / elapsed
                
                complete_count = sum(1 for c in task.chunks if c.is_complete)
                failed_count = sum(1 for c in task.chunks if c.is_failed)
                cancelled_count = sum(1 for c in task.chunks if c.status == "cancelled")
                
                # All segments complete
                if complete_count == len(task.chunks):
                    # Final size verification
                    actual_size = os.path.getsize(task.save_path)
                    if actual_size != task.total_size:
                        task.status = "failed"
                        task.end_time = time.time()
                        logger.error(
                            f"Size mismatch: expected {task.total_size}, got {actual_size}"
                        )
                        if self._on_error:
                            self._on_error(task, f"Incomplete: {actual_size}/{task.total_size}")
                        return
                    
                    task.status = "complete"
                    task.end_time = time.time()
                    logger.info(f"Download complete: {task.save_path}")
                    if self._on_complete:
                        self._on_complete(task)
                    return
                
                # All done (complete + failed)
                if complete_count + failed_count == len(task.chunks):
                    if failed_count > 0:
                        task.status = "failed"
                        task.end_time = time.time()
                        logger.error(f"Download failed: {failed_count} segments could not complete")
                        if self._on_error:
                            self._on_error(task, f"{failed_count} segments failed")
                    return
                
                # All cancelled
                if cancelled_count + failed_count == len(task.chunks):
                    task.status = "cancelled"
                    task.end_time = time.time()
                    if self._on_cancelled:
                        self._on_cancelled(task)
                    return
                
                # Paused — don't fire error, just wait
                if task.status == "paused":
                    # Workers are sleeping; just keep updating progress
                    pass
                
                # Check if all workers exited but queue still has segments
                worker_threads = [t for t in task._threads if "worker-" in t.name]
                if (worker_threads and 
                    all(not t.is_alive() for t in worker_threads) and
                    not task._segment_queue.empty()):
                    remaining = task._segment_queue.qsize()
                    task.status = "failed"
                    task.end_time = time.time()
                    logger.error(f"All links failed — {remaining} segments remain")
                    if self._on_error:
                        self._on_error(task, "All links failed — no workers remain")
                    return
            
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
    save_path = "D:/pi_project/LinkFusion/test_download.bin"
    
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
