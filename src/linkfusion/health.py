"""
Interface Health Monitor

Background monitoring of network interfaces for latency, packet loss,
and estimated throughput. Feeds LinkStatus data to the load balancer
and download splitter.

Uses psutil for fast interface discovery (no subprocess), and
ThreadPoolExecutor for concurrent health checks.

Robustness rules:
  * The monitor thread must never die. An exception in one cycle is logged
    and the loop continues; if it could not be contained, the GUI still
    learns about it via last_error / is_alive().
  * A monitoring cycle gets a budget derived from the real work it has to do,
    so a busy machine cannot cause a spurious "everything is down" reading.
  * Packet loss is a sliding window, not a lifetime ratio, so a link recovers
    its usability shortly after a outage instead of carrying the outage in its
    average for the rest of the program's life.
  * Throughput probes run on their own executor. They never delay a status
    update, and a probe that cannot transfer a meaningful sample is discarded
    rather than reported as an absurdly low throughput.
"""

import socket
import threading
import time
import logging
import math
from typing import Dict, List, Optional, Callable
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed

from linkfusion.models import LinkStatus, LinkState
from linkfusion.nic import NICDiscovery, SocketBinder, _make_session

logger = logging.getLogger(__name__)

# Targets for health checking
PING_TARGETS = [("1.1.1.1", 53), ("8.8.8.8", 53), ("9.9.9.9", 53)]
PING_TIMEOUT = 1.0                    # per-ping socket timeout (seconds)
PING_WORKERS = 10                     # concurrent pings per cycle
PING_SLACK = 0.5                      # head-room added to a cycle budget

# Throughput probe: streamed, capped, and only trusted above a floor.
# A tiny endpoint (a few hundred bytes) measures request overhead, not
# bandwidth, so samples below MIN_PROBE_BYTES are thrown away.
THROUGHPUT_TEST_URLS = [
    "https://speed.cloudflare.com/__down?bytes=2097152",  # 2MB — past TCP slow-start
]
PROBE_TIMEOUT = 15                    # per-probe timeout (seconds)
MAX_PROBE_BYTES = 2 * 1024 * 1024     # stop reading after this much
MIN_PROBE_BYTES = 256 * 1024          # below this the sample is meaningless
PROBE_WORKERS = 4                     # links probed concurrently

# Packet-loss window: the last N ping cycles, per target
LOSS_WINDOW_CYCLES = 10

# A link that is reachable but losing at least this much of its pings is
# reported DEGRADED (and excluded from bonding) rather than UP.
DEGRADED_LOSS_PERCENT = 50.0


class HealthChecker:
    """Performs health checks on a single interface."""

    @staticmethod
    def tcp_ping(nic_ip: str, target: str, port: int, timeout: float = PING_TIMEOUT) -> Optional[float]:
        """
        TCP ping to a target via a specific NIC.
        Returns latency in milliseconds, or None if failed.
        """
        start = time.time()
        sock = None
        try:
            sock = SocketBinder.create_bound_socket(nic_ip)
            sock.settimeout(timeout)
            sock.connect((target, port))
            latency = (time.time() - start) * 1000  # ms
            return latency
        except (socket.timeout, socket.error, OSError):
            return None
        finally:
            if sock:
                try:
                    sock.close()
                except Exception:
                    pass

    @staticmethod
    def throughput_probe(nic_ip: str, urls: Optional[List[str]] = None,
                         timeout: int = PROBE_TIMEOUT) -> Optional[float]:
        """
        Measure download throughput in bytes/second on one interface.

        Streams (never buffers the whole body) and stops at MAX_PROBE_BYTES.
        Returns None when no meaningful sample could be taken — callers keep
        the previous estimate instead of accepting a nonsense one.
        """
        if urls is None:
            urls = THROUGHPUT_TEST_URLS

        for url in urls:
            # perf_counter, not time(): on Windows time() ticks every ~16ms, so
            # a fast local sample measures an elapsed time of zero.
            start = time.perf_counter()
            session = _make_session(nic_ip)
            total = 0
            resp = None
            try:
                resp = session.get(url, timeout=(10, timeout), stream=True)
                resp.raise_for_status()
                for chunk in resp.iter_content(chunk_size=65536):
                    total += len(chunk)
                    if total >= MAX_PROBE_BYTES:
                        break
                elapsed = time.perf_counter() - start
                if total < MIN_PROBE_BYTES or elapsed < 1e-6:
                    logger.debug(f"Throughput probe ({url}) for {nic_ip}: only "
                                 f"{total} bytes in {elapsed:.2f}s — discarded")
                    continue
                return total / elapsed
            except Exception as e:
                logger.debug(f"Throughput probe ({url}) failed for {nic_ip}: {e}")
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
                session.close()

        return None


class HealthMonitor:
    """
    Background health monitor that tracks all interfaces.

    Uses psutil for fast discovery (no subprocess per cycle),
    ThreadPoolExecutor for concurrent pings, and publishes
    immutable snapshots for thread-safe GUI access.
    """

    def __init__(self, check_interval: float = 2.0,
                 throughput_interval: float = 300.0,
                 history_size: int = 20):
        self.check_interval = check_interval
        self.throughput_interval = throughput_interval
        self.history_size = history_size

        self._links: Dict[str, LinkStatus] = {}
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.RLock()
        self._stop_event = threading.Event()

        # Diagnostics for the UI: the monitor thread should never die, but if
        # something goes wrong the caller can see it instead of guessing.
        self.last_error: Optional[str] = None
        self.consecutive_failures = 0

        # Callbacks for UI updates
        self._on_update_callbacks: List[Callable] = []

        # Latency history per interface
        self._latency_history: Dict[str, deque] = {}
        self._throughput_history: Dict[str, deque] = {}
        # Sliding window of per-target ping success (True/False) per interface
        self._ping_history: Dict[str, deque] = {}

        # Throughput probes run off the update path entirely
        self._probe_executor: Optional[ThreadPoolExecutor] = None
        self._probe_inflight: set = set()

    def on_update(self, callback: Callable):
        """Register a callback for link status updates."""
        self._on_update_callbacks.append(callback)

    def start(self):
        """Start the health monitor in the background."""
        if self._running:
            return
        self._running = True
        self._stop_event.clear()
        if self._probe_executor is None:
            self._probe_executor = ThreadPoolExecutor(
                max_workers=PROBE_WORKERS, thread_name_prefix="lf-throughput")
        # Initial discovery
        self.discover_and_init()
        self._thread = threading.Thread(target=self._monitor_loop, daemon=True,
                                        name="health-monitor")
        self._thread.start()
        logger.info("Health monitor started")

    def stop(self):
        """Stop the health monitor."""
        self._running = False
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=5)
            self._thread = None
        executor, self._probe_executor = self._probe_executor, None
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)
        logger.info("Health monitor stopped")

    def is_alive(self) -> bool:
        """Whether the monitor loop is currently running."""
        return self._running and self._thread is not None and self._thread.is_alive()

    def discover_and_init(self):
        """Discover interfaces and initialize their status."""
        interfaces = NICDiscovery.get_interfaces()

        with self._lock:
            for iface in interfaces:
                ip = iface.get("ip_address", "")
                if not ip:
                    continue

                name = iface["name"]
                if name not in self._links:
                    self._links[name] = LinkStatus(
                        name=name,
                        description=iface.get("description", ""),
                        interface_index=iface.get("index", 0),
                        mac_address=iface.get("mac", ""),
                        ip_address=ip,
                        state=LinkState.UP if iface.get("status", "").lower() == "up" else LinkState.DOWN,
                    )
                    self._latency_history[name] = deque(maxlen=self.history_size)
                    self._throughput_history[name] = deque(maxlen=self.history_size)
                    self._ping_history[name] = deque(
                        maxlen=LOSS_WINDOW_CYCLES * len(PING_TARGETS))
                    logger.info(f"Tracking interface: {name} ({ip})")
                elif self._links[name].ip_address != ip:
                    # Reconnected with a new address: old probe data and ping
                    # window describe the previous session.
                    logger.info(f"Interface {name} re-addressed "
                                f"{self._links[name].ip_address} -> {ip}")
                    self._links[name].ip_address = ip
                    self._throughput_history[name] = deque(maxlen=self.history_size)
                    self._links[name].est_throughput = 0.0
                    self.reset_stats(name)

            # Remove interfaces that no longer exist
            active_names = {iface["name"] for iface in interfaces if iface.get("ip_address")}
            for name in list(self._links.keys()):
                if name not in active_names:
                    del self._links[name]
                    self._latency_history.pop(name, None)
                    self._throughput_history.pop(name, None)
                    self._ping_history.pop(name, None)
                    self._probe_inflight.discard(name)

    def get_links(self) -> Dict[str, LinkStatus]:
        """Get current link statuses (thread-safe snapshot)."""
        with self._lock:
            return {name: LinkStatus(
                name=link.name,
                description=link.description,
                interface_index=link.interface_index,
                mac_address=link.mac_address,
                ip_address=link.ip_address,
                state=link.state,
                avg_latency=link.avg_latency,
                packet_loss=link.packet_loss,
                est_throughput=link.est_throughput,
                last_updated=link.last_updated,
                ping_count=link.ping_count,
                ping_success=link.ping_success,
                ping_failures=link.ping_failures,
                user_disabled=link.user_disabled,
            ) for name, link in self._links.items()}

    def set_link_disabled(self, link_name: str, disabled: bool):
        """User override: include/exclude a link from bonding."""
        with self._lock:
            if link_name in self._links:
                self._links[link_name].user_disabled = disabled

    def get_usable_links(self) -> List[LinkStatus]:
        """Get only usable (up and not degraded) links."""
        with self._lock:
            return [link for link in self._links.values() if link.is_usable]

    def _monitor_loop(self):
        """Main monitoring loop. Never exits on error — a failed cycle is
        logged, reported through last_error, and the next cycle is attempted."""
        last_probe: Dict[str, float] = {}
        cycle_count = 0

        while self._running:
            try:
                # Fix #7: Only re-discover every 10th cycle (~20s)
                cycle_count += 1
                if cycle_count % 10 == 0:
                    self.discover_and_init()

                with self._lock:
                    links = list(self._links.values())

                # Fix #8: Run all pings concurrently
                self._check_links_concurrent(links)

                # Throughput probes less frequently — dispatched to their own
                # executor so they never hold up status updates. Links with
                # no estimate yet are probed every 30 s until one succeeds
                # (a link that appears late must not wait the full interval
                # and score as 1 B/s in the balancer meanwhile).
                now = time.time()
                due = self._throughput_due(links, last_probe, now)
                if due:
                    self._dispatch_throughput_probes(due)
                    for link in due:
                        last_probe[link.name] = now

                # Notify callbacks with snapshot
                if self._on_update_callbacks:
                    snapshot = self.get_links()
                    for callback in self._on_update_callbacks:
                        try:
                            callback(snapshot)
                        except Exception as e:
                            logger.error(f"Update callback error: {e}")

                if self.consecutive_failures:
                    logger.info(f"Health monitor recovered after "
                                f"{self.consecutive_failures} failed cycle(s)")
                self.consecutive_failures = 0
                self.last_error = None

            except Exception as e:
                self.consecutive_failures += 1
                self.last_error = f"{type(e).__name__}: {e}"
                logger.exception(f"Health check cycle failed "
                                 f"(#{self.consecutive_failures}), continuing")

            # Interruptible sleep
            self._stop_event.wait(max(0.5, self.check_interval))

    def _check_links_concurrent(self, links: List[LinkStatus]):
        """Fix #8: Check all links concurrently using ThreadPoolExecutor."""
        if not links:
            return

        # Build all ping tasks: (link, target, port)
        tasks = []
        for link in links:
            if not link.ip_address:
                continue
            for target, port in PING_TARGETS:
                tasks.append((link, target, port))

        if not tasks:
            return

        results: Dict[str, List] = {link.name: [] for link in links}
        settled: Dict[str, int] = {link.name: 0 for link in links}

        # Budget for the whole cycle. pings take PING_TIMEOUT each and run
        # PING_WORKERS at a time, so the honest worst case is
        # ceil(tasks/workers) * timeout — using a smaller budget would make a
        # merely busy machine time out the cycle and mark every link DOWN.
        waves = math.ceil(len(tasks) / PING_WORKERS)
        budget = max(self.check_interval, waves * PING_TIMEOUT + PING_SLACK)

        executor = ThreadPoolExecutor(max_workers=min(len(tasks), PING_WORKERS))
        try:
            futures = {}
            for link, target, port in tasks:
                future = executor.submit(HealthChecker.tcp_ping,
                                         link.ip_address, target, port,
                                         timeout=PING_TIMEOUT)
                futures[future] = link.name

            try:
                for future in as_completed(futures, timeout=budget):
                    link_name = futures[future]
                    settled[link_name] = settled.get(link_name, 0) + 1
                    try:
                        latency = future.result()
                        if latency is not None:
                            results.setdefault(link_name, []).append(latency)
                    except Exception:
                        pass
            except TimeoutError:
                # Only the unfinished pings are unknown; keep their links at
                # their current state instead of declaring them down.
                unfinished = sum(1 for f in futures if not f.done())
                logger.warning(f"Ping cycle exceeded its {budget:.1f}s budget — "
                               f"{unfinished} probe(s) skipped this cycle")
        finally:
            # Do not block the loop waiting for stragglers.
            executor.shutdown(wait=False, cancel_futures=True)

        self._apply_ping_results(links, results, settled)

    def _apply_ping_results(self, links: List[LinkStatus], results: Dict[str, List],
                            settled: Dict[str, int]):
        """Fold one cycle of ping results into link state."""
        with self._lock:
            for link in links:
                name = link.name
                n_settled = settled.get(name, 0)
                if n_settled == 0:
                    continue  # nothing was actually measured — leave state alone

                latencies = results.get(name, [])
                successes = len(latencies)
                failures = n_settled - successes

                link.ping_count += n_settled
                link.ping_success += successes
                link.ping_failures += failures

                window = self._ping_history.setdefault(
                    name, deque(maxlen=LOSS_WINDOW_CYCLES * len(PING_TARGETS)))
                window.extend([True] * successes)
                window.extend([False] * failures)
                # Sliding window: reflects the last few seconds, not the whole
                # session, so a link recovers once it stops dropping packets.
                link.packet_loss = (window.count(False) / len(window)) * 100 \
                    if window else 0.0

                if latencies:
                    avg = sum(latencies) / len(latencies)
                    hist = self._latency_history.setdefault(
                        name, deque(maxlen=self.history_size))
                    hist.append(avg)
                    link.avg_latency = sum(hist) / len(hist)
                    link.state = (LinkState.DEGRADED
                                  if link.packet_loss >= DEGRADED_LOSS_PERCENT
                                  else LinkState.UP)
                else:
                    link.avg_latency = float('inf')
                    link.state = LinkState.DOWN

                link.last_updated = time.time()

    def _throughput_due(self, links: List[LinkStatus], last_probe: Dict[str, float],
                        now: float) -> List[LinkStatus]:
        """Usable links whose throughput probe is due at `now`.

        Links with no estimate yet are due every 30 s; measured links
        wait the full throughput_interval.
        """
        due = []
        for link in links:
            if not link.is_usable or not link.ip_address:
                continue
            interval = min(30.0, self.throughput_interval) if link.est_throughput <= 0 else self.throughput_interval
            if now - last_probe.get(link.name, 0.0) >= interval:
                due.append(link)
        return due

    def _dispatch_throughput_probes(self, links: List[LinkStatus]):
        """Queue throughput probes for usable links without waiting for them."""
        if self._probe_executor is None:
            return
        for link in links:
            if not link.is_usable or not link.ip_address:
                continue
            if link.name in self._probe_inflight:
                continue
            self._probe_inflight.add(link.name)
            try:
                future = self._probe_executor.submit(
                    HealthChecker.throughput_probe, link.ip_address)
            except RuntimeError:
                # Executor shut down during teardown
                self._probe_inflight.discard(link.name)
                return
            future.add_done_callback(
                lambda fut, link_name=link.name: self._store_throughput(link_name, fut))

    def _store_throughput(self, link_name: str, future):
        """Record a completed probe (runs on the probe executor)."""
        try:
            bps = future.result()
        except Exception as e:
            logger.debug(f"Throughput probe error for {link_name}: {e}")
            bps = None
        finally:
            self._probe_inflight.discard(link_name)

        if bps is None:
            return
        with self._lock:
            link = self._links.get(link_name)
            if link is None:
                return
            hist = self._throughput_history.setdefault(
                link_name, deque(maxlen=self.history_size))
            hist.append(bps)
            link.est_throughput = sum(hist) / len(hist)
            logger.debug(f"Throughput for {link_name}: {link.est_throughput:.0f} B/s")

    def _probe_throughput(self, link: LinkStatus):
        """Probe throughput for a single link, synchronously."""
        bps = HealthChecker.throughput_probe(link.ip_address)

        if bps is not None:
            with self._lock:
                hist = self._throughput_history.setdefault(link.name, deque(maxlen=self.history_size))
                hist.append(bps)
                link.est_throughput = sum(hist) / len(hist)
                logger.debug(f"Throughput for {link.name}: {link.est_throughput:.0f} B/s")

    def reset_stats(self, link_name: str = None):
        """Reset ping statistics for one or all links."""
        with self._lock:
            names = [link_name] if link_name else list(self._links.keys())
            for name in names:
                if name in self._links:
                    self._links[name].ping_count = 0
                    self._links[name].ping_success = 0
                    self._links[name].ping_failures = 0
                    self._links[name].packet_loss = 0
                    self._ping_history[name] = deque(
                        maxlen=LOSS_WINDOW_CYCLES * len(PING_TARGETS))


def test_health_monitor():
    """Test the health monitor."""
    print("=" * 60)
    print("LinkFusion - Health Monitor Test")
    print("=" * 60)

    monitor = HealthMonitor(check_interval=2.0, throughput_interval=10.0)

    def on_update(links):
        print("\n--- Link Status Update ---")
        for name, link in links.items():
            print(f"  {link}")

    monitor.on_update(on_update)
    monitor.start()

    try:
        for i in range(15):
            if not monitor._running:
                break
            time.sleep(1)
            print(f"\rMonitoring... {i+1}s", end="", flush=True)
    except KeyboardInterrupt:
        print("\nStopping monitor...")
    finally:
        monitor.stop()

    print("\n" + "=" * 60)
    print("Health monitor test complete")
    print("=" * 60)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    test_health_monitor()
