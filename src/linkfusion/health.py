"""
Interface Health Monitor

Background monitoring of network interfaces for latency, packet loss,
and estimated throughput. Feeds LinkStatus data to the load balancer
and download splitter.

Uses psutil for fast interface discovery (no subprocess), and
ThreadPoolExecutor for concurrent health checks.
"""

import socket
import threading
import time
import logging
from typing import Dict, List, Optional, Callable
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

from linkfusion.models import LinkStatus, LinkState
from linkfusion.nic import NICDiscovery, SocketBinder, _make_session

logger = logging.getLogger(__name__)

# Targets for health checking
PING_TARGETS = [("1.1.1.1", 53), ("8.8.8.8", 53), ("9.9.9.9", 53)]
THROUGHPUT_TEST_URLS = [
    "https://speed.cloudflare.com/__down?bytes=5242880",  # 5MB — past TCP slow-start
    "https://1.1.1.1/cdn-cgi/trace",  # Tiny backup via Cloudflare DNS
]


class HealthChecker:
    """Performs health checks on a single interface."""
    
    @staticmethod
    def tcp_ping(nic_ip: str, target: str, port: int, timeout: float = 1.0) -> Optional[float]:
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
                         timeout: int = 15) -> Optional[float]:
        """
        Quick throughput probe: download a small chunk and measure speed.
        Uses requests with source-IP binding — supports HTTPS.
        Tries multiple URLs for resilience.
        """
        if urls is None:
            urls = THROUGHPUT_TEST_URLS
        
        for url in urls:
            start = time.time()
            session = _make_session(nic_ip)
            try:
                resp = session.get(url, timeout=timeout, stream=True)
                resp.raise_for_status()
                # Consume the response
                data = resp.content
                elapsed = time.time() - start
                if elapsed > 0 and data:
                    return len(data) / elapsed
            except Exception as e:
                logger.debug(f"Throughput probe ({url}) failed for {nic_ip}: {e}")
            finally:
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
                 throughput_interval: float = 30.0,
                 history_size: int = 20):
        self.check_interval = check_interval
        self.throughput_interval = throughput_interval
        self.history_size = history_size
        
        self._links: Dict[str, LinkStatus] = {}
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.RLock()
        
        # Callbacks for UI updates
        self._on_update_callbacks: List[Callable] = []
        
        # Latency history per interface
        self._latency_history: Dict[str, deque] = {}
        self._throughput_history: Dict[str, deque] = {}
    
    def on_update(self, callback: Callable):
        """Register a callback for link status updates."""
        self._on_update_callbacks.append(callback)
    
    def start(self):
        """Start the health monitor in the background."""
        if self._running:
            return
        self._running = True
        # Initial discovery
        self.discover_and_init()
        self._thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._thread.start()
        logger.info("Health monitor started")
    
    def stop(self):
        """Stop the health monitor."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)
            self._thread = None
        logger.info("Health monitor stopped")
    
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
                    logger.info(f"Tracking interface: {name} ({ip})")
            
            # Remove interfaces that no longer exist
            active_names = {iface["name"] for iface in interfaces if iface.get("ip_address")}
            for name in list(self._links.keys()):
                if name not in active_names:
                    del self._links[name]
    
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
        """Main monitoring loop."""
        last_throughput_time = 0
        cycle_count = 0
        
        while self._running:
            # Fix #7: Only re-discover every 10th cycle (~20s)
            cycle_count += 1
            if cycle_count % 10 == 0:
                self.discover_and_init()
            
            with self._lock:
                links = list(self._links.values())
            
            # Fix #8: Run all pings concurrently
            self._check_links_concurrent(links)
            
            # Throughput probe less frequently
            now = time.time()
            if now - last_throughput_time >= self.throughput_interval:
                for link in links:
                    if not link.is_usable or not link.ip_address:
                        continue
                    self._probe_throughput(link)
                last_throughput_time = now
            
            # Notify callbacks with snapshot
            if self._on_update_callbacks:
                snapshot = self.get_links()
                for callback in self._on_update_callbacks:
                    try:
                        callback(snapshot)
                    except Exception as e:
                        logger.error(f"Update callback error: {e}")
            
            # Sleep with interrupt check
            for _ in range(int(self.check_interval * 10)):
                if not self._running:
                    break
                time.sleep(0.1)
    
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
        
        # Run all pings concurrently, capped at check_interval total time
        results: Dict[str, List] = {link.name: [] for link in links}
        
        with ThreadPoolExecutor(max_workers=min(len(tasks), 10)) as executor:
            futures = {}
            for link, target, port in tasks:
                future = executor.submit(HealthChecker.tcp_ping,
                                         link.ip_address, target, port, timeout=1.0)
                futures[future] = link.name
            
            for future in as_completed(futures, timeout=self.check_interval):
                link_name = futures[future]
                try:
                    latency = future.result()
                    if latency is not None:
                        results.setdefault(link_name, []).append(latency)
                except Exception:
                    pass
        
        # Update link statuses with results
        with self._lock:
            for link in links:
                name = link.name
                latencies = results.get(name, [])
                
                if latencies:
                    avg = sum(latencies) / len(latencies)
                    hist = self._latency_history.setdefault(name, deque(maxlen=self.history_size))
                    hist.append(avg)
                    link.avg_latency = sum(hist) / len(hist)
                    link.state = LinkState.UP
                    link.ping_success += len(latencies)
                else:
                    if link.ping_count > 0:
                        link.avg_latency = float('inf')
                    link.state = LinkState.DOWN
                    link.ping_failures += len(PING_TARGETS)
                
                link.ping_count += len(PING_TARGETS)
                
                if link.ping_count > 0:
                    link.packet_loss = (link.ping_failures / link.ping_count) * 100
                
                link.last_updated = time.time()
    
    def _probe_throughput(self, link: LinkStatus):
        """Probe throughput for a single link."""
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
