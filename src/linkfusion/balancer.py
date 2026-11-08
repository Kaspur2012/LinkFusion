"""
Multi-WAN Flow-Level Load Balancer

Distributes outbound connections across available network interfaces.
Uses per-flow (5-tuple) assignment with sticky sessions — once a
connection is assigned to a link, it stays there for its lifetime.

Includes a SOCKS5 proxy server that balances client connections
across NICs using source-IP binding on the upstream leg.
"""

import logging
import socket
import struct
import threading
import time
from collections import defaultdict
from typing import Dict, List, Optional, Callable, Tuple
from dataclasses import dataclass, field

from linkfusion.models import LinkStatus, LinkState
from linkfusion.health import HealthMonitor
from linkfusion.nic import SocketBinder

logger = logging.getLogger(__name__)

# Connection lifetimes for the SOCKS5 proxy.
# The handshake must not be able to hold a thread hostage, but once a tunnel is
# up an idle connection is normal (keep-alive, a paused browser tab) and must
# NOT be torn down after a few seconds. The idle timeout exists only so that a
# half-open connection — a client that vanished without FIN — cannot leak a
# thread and two sockets forever.
HANDSHAKE_TIMEOUT = 10.0
CONNECT_TIMEOUT = 10.0
IDLE_TIMEOUT = 300.0
BRIDGE_JOIN_TIMEOUT = 5.0


@dataclass
class FlowRule:
    """A routing rule for a specific flow."""
    src_ip: str
    src_port: int
    dst_ip: str
    dst_port: int
    protocol: str = "tcp"
    
    assigned_link: str = ""
    assigned_time: float = field(default_factory=time.time)
    bytes_transferred: int = 0
    
    @property
    def key(self) -> str:
        return f"{self.protocol}:{self.src_ip}:{self.src_port}:{self.dst_ip}:{self.dst_port}"
    
    def __hash__(self):
        return hash(self.key)
    
    def __eq__(self, other):
        if isinstance(other, FlowRule):
            return self.key == other.key
        return False


class LoadBalancer:
    """
    Flow-level load balancer that assigns connections to NICs.
    
    Strategy: Weighted assignment based on link health metrics.
    - New flows assigned to link with most spare capacity
    - Sticky sessions: flow stays on assigned link
    - Automatic failover: if assigned link drops, reassign flow
    """
    
    def __init__(self, health_monitor: Optional[HealthMonitor] = None):
        self.health_monitor = health_monitor
        self._rules: Dict[str, FlowRule] = {}
        self._lock = threading.RLock()
        self._link_counters: Dict[str, int] = defaultdict(int)
        
        self._on_flow_assigned: Optional[Callable] = None
        self._on_link_failure: Optional[Callable] = None
        
        self._auto_balance = True
        self._balance_interval = 30
        self._running = False
        self._stop_event = threading.Event()
        self._balance_thread: Optional[threading.Thread] = None
    
    def on_flow_assigned(self, callback: Callable):
        self._on_flow_assigned = callback
    
    def on_link_failure(self, callback: Callable):
        self._on_link_failure = callback
    
    def start(self):
        self._running = True
        self._stop_event.clear()
        if self._auto_balance and self.health_monitor:
            self._balance_thread = threading.Thread(target=self._balance_loop, daemon=True,
                                                    name="load-balancer")
            self._balance_thread.start()
        logger.info("Load balancer started")
    
    def stop(self):
        """Stop the balancer. Returns as soon as the loop wakes up — it sleeps
        on an Event, so closing the window no longer waits out the interval."""
        self._running = False
        self._stop_event.set()
        if self._balance_thread:
            self._balance_thread.join(timeout=5)
            self._balance_thread = None
        logger.info("Load balancer stopped")
    
    def assign_flow(self, src_ip: str, src_port: int, dst_ip: str,
                    dst_port: int, protocol: str = "tcp") -> Optional[str]:
        """
        Assign a flow to a link. Returns link name, or None if no links available.
        Sticky sessions: existing assignment is reused.
        """
        with self._lock:
            flow_key = f"{protocol}:{src_ip}:{src_port}:{dst_ip}:{dst_port}"
            
            # Check for existing assignment
            if flow_key in self._rules:
                existing = self._rules[flow_key]
                if self._is_link_up(existing.assigned_link):
                    return existing.assigned_link
                else:
                    del self._rules[flow_key]
                    if self._on_link_failure:
                        self._on_link_failure(existing.assigned_link, [existing])
            
            # Get available links
            links = self._get_available_links()
            if not links:
                return None
            
            # Select best link
            link_name = self._select_link(links)
            
            rule = FlowRule(
                src_ip=src_ip, src_port=src_port,
                dst_ip=dst_ip, dst_port=dst_port,
                protocol=protocol, assigned_link=link_name,
            )
            self._rules[flow_key] = rule
            
            if self._on_flow_assigned:
                self._on_flow_assigned(rule)
            
            logger.debug(f"Flow {flow_key} -> {link_name}")
            return link_name
    
    def get_flow_link(self, src_ip: str, src_port: int, dst_ip: str,
                      dst_port: int, protocol: str = "tcp") -> Optional[str]:
        """Get the assigned link for an existing flow."""
        with self._lock:
            flow_key = f"{protocol}:{src_ip}:{src_port}:{dst_ip}:{dst_port}"
            rule = self._rules.get(flow_key)
            return rule.assigned_link if rule else None
    
    def get_active_flows(self) -> List[FlowRule]:
        with self._lock:
            return list(self._rules.values())
    
    def get_flows_per_link(self) -> Dict[str, int]:
        with self._lock:
            counts = defaultdict(int)
            for rule in self._rules.values():
                counts[rule.assigned_link] += 1
            return dict(counts)
    
    def remove_flow(self, src_ip: str, src_port: int, dst_ip: str,
                    dst_port: int, protocol: str = "tcp"):
        with self._lock:
            flow_key = f"{protocol}:{src_ip}:{src_port}:{dst_ip}:{dst_port}"
            self._rules.pop(flow_key, None)
    
    def update_bytes(self, src_ip: str, src_port: int, dst_ip: str,
                     dst_port: int, protocol: str, bytes_count: int):
        with self._lock:
            flow_key = f"{protocol}:{src_ip}:{src_port}:{dst_ip}:{dst_port}"
            if flow_key in self._rules:
                self._rules[flow_key].bytes_transferred += bytes_count
    
    def _get_available_links(self) -> List[LinkStatus]:
        if self.health_monitor:
            return self.health_monitor.get_usable_links()
        return []
    
    def _is_link_up(self, link_name: str) -> bool:
        if self.health_monitor:
            links = self.health_monitor.get_links()
            link = links.get(link_name)
            # An interface the monitor no longer knows about is gone — treat it
            # as down, otherwise a sticky rule pointing at a disappeared NIC is
            # reused forever (loopback source ports get recycled constantly).
            return link.is_usable if link else False
        return True
    
    def _select_link(self, links: List[LinkStatus]) -> str:
        """Select best link: throughput / (current_flows + 1) / latency."""
        if not links:
            return ""
        if len(links) == 1:
            return links[0].name
        
        flow_counts = self.get_flows_per_link()
        best_link = None
        best_score = -1
        
        for link in links:
            current_flows = flow_counts.get(link.name, 0)
            throughput = max(link.est_throughput, 1)
            latency = max(link.avg_latency, 1)
            score = throughput / ((current_flows + 1) * latency)
            
            if score > best_score:
                best_score = score
                best_link = link
        
        if best_link:
            return best_link.name
        
        return links[0].name
    
    def _balance_loop(self):
        """Periodically re-point flows whose link has gone away.

        Note the honest limit: re-assigning a rule only affects connections
        that ask for a link again. A TCP socket already established on a dead
        link cannot be migrated — the application has to reconnect, at which
        point it gets the new assignment.

        Sleeps on an Event so stop() does not have to wait for the interval.
        """
        while self._running:
            if self._stop_event.wait(self._balance_interval):
                break
            if not self.health_monitor:
                continue

            links = self.health_monitor.get_links()
            stale = []
            with self._lock:
                for flow_key, rule in list(self._rules.items()):
                    link = links.get(rule.assigned_link)
                    if link is None or not link.is_usable:
                        stale.append(flow_key)

            if not stale:
                continue

            available = self.health_monitor.get_usable_links()
            if not available:
                logger.warning(f"{len(stale)} flow(s) are on down links and no "
                               f"link is usable — keeping their assignments")
                continue

            with self._lock:
                for flow_key in stale:
                    rule = self._rules.get(flow_key)
                    if rule is None:
                        continue
                    new_link = self._select_link(available)
                    if not new_link or new_link == rule.assigned_link:
                        continue
                    logger.info(f"Reassigning flow {flow_key} from "
                                f"{rule.assigned_link} (down) to {new_link}")
                    rule.assigned_link = new_link
                    rule.assigned_time = time.time()


class SOCKS5Proxy:
    """
    SOCKS5 proxy server that balances connections across NICs.
    
    Listens on a local port. When a client connects:
    1. Performs SOCKS5 handshake
    2. Resolves target address
    3. Asks LoadBalancer to pick a NIC
    4. Opens upstream connection bound to that NIC's IP
    5. Bridges data between client and upstream
    
    Point browsers/apps at 127.0.0.1:<port> as SOCKS5 proxy to get balanced traffic.
    """
    
    # SOCKS5 constants
    SOCKS5_VERSION = 0x05
    METHOD_NO_AUTH = 0x00
    CMD_CONNECT = 0x01
    ATYP_IPV4 = 0x01
    ATYP_DOMAIN = 0x03
    ATYP_IPV6 = 0x04
    REP_SUCCESS = 0x00
    REP_ADDR_NOT_SUPPORTED = 0x08
    
    def __init__(self, load_balancer: LoadBalancer, host: str = "127.0.0.1", port: int = 1080):
        self.lb = load_balancer
        self.host = host
        self.port = port
        self._running = False
        self._server_thread: Optional[threading.Thread] = None
        self._server_socket: Optional[socket.socket] = None
        self._active_clients: set = set()  # Track (client_sock, upstream_sock) pairs
        self._clients_lock = threading.Lock()
    
    @property
    def is_running(self) -> bool:
        """Whether the proxy is listening. Public so callers need not touch _running."""
        return self._running
    
    def start(self) -> bool:
        """Start the SOCKS5 proxy server. Returns True on success."""
        if self._running:
            return True
        
        self._running = True
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self._server_socket.bind((self.host, self.port))
        except OSError as e:
            logger.error(f"Failed to bind SOCKS5 proxy to {self.host}:{self.port}: {e}")
            self._running = False
            self._server_socket.close()
            self._server_socket = None
            return False
        
        self._server_socket.listen(128)
        self._server_socket.settimeout(1.0)
        
        self._server_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._server_thread.start()
        logger.info(f"SOCKS5 proxy listening on {self.host}:{self.port}")
        return True
    
    def stop(self):
        """Stop the proxy server and close all active connections."""
        self._running = False
        if self._server_socket:
            self._server_socket.close()
            self._server_socket = None
        if self._server_thread:
            self._server_thread.join(timeout=5)
            self._server_thread = None
        
        # Close all active client connections
        with self._clients_lock:
            for client_sock, upstream_sock in self._active_clients:
                for sock in [client_sock, upstream_sock]:
                    if sock:
                        try:
                            sock.shutdown(socket.SHUT_RDWR)
                        except Exception:
                            pass
                        try:
                            sock.close()
                        except Exception:
                            pass
            self._active_clients.clear()
        
        logger.info("SOCKS5 proxy stopped")
    
    def _recv_exact(self, sock: socket.socket, n: int) -> bytes:
        """Read exactly n bytes, looping over partial reads."""
        buf = bytearray()
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("Connection closed while reading SOCKS5 message")
            buf.extend(chunk)
        return bytes(buf)
    
    def _accept_loop(self):
        """Accept incoming client connections."""
        while self._running:
            try:
                client_sock, addr = self._server_socket.accept()
                # Handshake deadline only — see the note on IDLE_TIMEOUT
                client_sock.settimeout(HANDSHAKE_TIMEOUT)
                t = threading.Thread(target=self._handle_client, args=(client_sock, addr), daemon=True)
                t.start()
            except socket.timeout:
                continue
            except OSError:
                if self._running:
                    logger.debug("Server socket error")
                break
    
    def _handle_client(self, client_sock: socket.socket, addr: tuple):
        """Handle a single SOCKS5 client connection."""
        logger.debug(f"Client connected from {addr}")
        upstream_sock = None
        flow = None

        try:
            # Step 1: Version/method negotiation
            version, methods = self._read_handshake(client_sock)
            if version != self.SOCKS5_VERSION:
                logger.warning(f"Unsupported SOCKS version: {version}")
                return
            
            # Reply: no authentication
            client_sock.sendall(bytes([self.SOCKS5_VERSION, self.METHOD_NO_AUTH]))
            
            # Step 2: Read request
            version, cmd, _, atyp = self._read_request_header(client_sock)
            if cmd != self.CMD_CONNECT:
                logger.warning(f"Unsupported command: {cmd}")
                self._send_reply(client_sock, 0x07)  # Command not supported
                return
            
            # Reject IPv6 — not fully supported end-to-end
            if atyp == self.ATYP_IPV6:
                self._send_reply(client_sock, self.REP_ADDR_NOT_SUPPORTED)
                return
            
            # Step 3: Resolve target address
            dst_ip, dst_port = self._read_address(client_sock, atyp)
            
            if not dst_ip:
                self._send_reply(client_sock, 0x04)  # Host unreachable
                return
            
            # Resolve hostname if needed
            try:
                resolved = socket.getaddrinfo(dst_ip, dst_port, socket.AF_INET, socket.SOCK_STREAM)
                dst_ip = resolved[0][4][0]
            except socket.gaierror:
                self._send_reply(client_sock, 0x04)
                return
            
            # Step 4: Get source info for load balancing
            src_ip, src_port = client_sock.getpeername()
            flow = (src_ip, src_port, dst_ip, dst_port, "tcp")
            
            # Step 5: Ask load balancer to pick a NIC
            link_name = self.lb.assign_flow(src_ip, src_port, dst_ip, dst_port, "tcp")
            nic_ip = self._find_nic_ip(link_name) if link_name else None
            
            # Step 6: Connect upstream via specific NIC
            if nic_ip:
                logger.info(f"Proxying {src_ip}:{src_port} -> {dst_ip}:{dst_port} "
                           f"via {link_name} ({nic_ip})")
                upstream_sock = SocketBinder.create_bound_socket(nic_ip)
            else:
                logger.info(f"Proxying {src_ip}:{src_port} -> {dst_ip}:{dst_port} "
                           f"(no specific NIC)")
                upstream_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            
            upstream_sock.settimeout(CONNECT_TIMEOUT)
            upstream_sock.connect((dst_ip, dst_port))
            
            # The tunnel is established and the handshake deadlines are over.
            # An idle tunnel is normal (keep-alive, a tab the user stopped
            # looking at), so both legs get the long idle timeout instead of
            # the client leg keeping its 10s handshake deadline — which used to
            # kill every connection that went quiet for 10 seconds.
            client_sock.settimeout(IDLE_TIMEOUT)
            upstream_sock.settimeout(IDLE_TIMEOUT)
            
            # Track active connection for clean shutdown
            with self._clients_lock:
                self._active_clients.add((client_sock, upstream_sock))
            
            # Step 7: Send success reply with our local address
            local_ip, local_port = upstream_sock.getsockname()
            self._send_reply(client_sock, self.REP_SUCCESS, local_ip, local_port)
            
            # Step 8: Bridge data between client and upstream
            self._bridge(client_sock, upstream_sock)
        
        except Exception as e:
            logger.debug(f"Proxy error for {addr}: {e}")
        finally:
            # Remove from active set
            with self._clients_lock:
                self._active_clients.discard((client_sock, upstream_sock))
            
            # This 5-tuple is finished. Without dropping the rule the table
            # grows for the life of the process, and a recycled loopback source
            # port would inherit a stale assignment (possibly a dead NIC).
            if flow:
                try:
                    self.lb.remove_flow(*flow)
                except Exception as e:
                    logger.debug(f"Could not drop flow rule: {e}")
            
            for sock in [client_sock, upstream_sock]:
                if sock:
                    try:
                        sock.close()
                    except Exception:
                        pass
    
    def _read_handshake(self, sock: socket.socket) -> tuple:
        """Read SOCKS5 version/method handshake using exact reads."""
        header = self._recv_exact(sock, 2)  # VER, NMETHODS
        version, nmethods = header[0], header[1]
        methods = list(self._recv_exact(sock, nmethods)) if nmethods else []
        return version, methods
    
    def _read_request_header(self, sock: socket.socket) -> tuple:
        """Read SOCKS5 request header using exact reads."""
        data = self._recv_exact(sock, 4)  # VER, CMD, RSV, ATYP
        return data[0], data[1], data[2], data[3]
    
    def _read_address(self, sock: socket.socket, atyp: int) -> tuple:
        """Read target address from SOCKS5 request using exact reads."""
        if atyp == self.ATYP_IPV4:
            data = self._recv_exact(sock, 6)
            ip = ".".join(str(b) for b in data[:4])
            port = struct.unpack("!H", data[4:6])[0]
            return ip, port
        
        elif atyp == self.ATYP_DOMAIN:
            length = self._recv_exact(sock, 1)[0]
            domain = self._recv_exact(sock, length)
            port = struct.unpack("!H", self._recv_exact(sock, 2))[0]
            return domain.decode("utf-8"), port
        
        # IPv6 handled by caller (rejected before reaching here)
        return "", 0
    
    def _send_reply(self, sock: socket.socket, reply: int,
                    bnd_ip: str = "0.0.0.0", bnd_port: int = 0):
        """Send SOCKS5 reply."""
        try:
            addr_bytes = socket.inet_aton(bnd_ip)
            atyp = self.ATYP_IPV4
        except socket.error:
            atyp = self.ATYP_IPV4
            addr_bytes = socket.inet_aton("0.0.0.0")
        
        port_bytes = struct.pack("!H", bnd_port)
        sock.sendall(bytes([self.SOCKS5_VERSION, reply, 0x00, atyp]) + addr_bytes + port_bytes)
    
    def _bridge(self, client_sock: socket.socket, upstream_sock: socket.socket):
        """Bridge data between client and upstream sockets.

        When one direction ends, the other has to be released too: a thread
        blocked in recv() on the surviving leg would otherwise keep this
        handler thread and both sockets pinned until the idle timeout expired.
        """
        stop_event = threading.Event()

        def forward(src, dst, name):
            try:
                while not stop_event.is_set():
                    data = src.recv(65536)
                    if not data:
                        break
                    dst.sendall(data)
            except socket.timeout:
                logger.info(f"{name}: no traffic for {IDLE_TIMEOUT:.0f}s, closing tunnel")
            except Exception as e:
                logger.debug(f"{name} forward error: {e}")
            finally:
                stop_event.set()
                # Unblock the recv() waiting on the other leg.
                self._shutdown_pair(client_sock, upstream_sock)

        t1 = threading.Thread(target=forward, args=(client_sock, upstream_sock, "C->U"), daemon=True)
        t2 = threading.Thread(target=forward, args=(upstream_sock, client_sock, "U->C"), daemon=True)
        t1.start()
        t2.start()
        try:
            t1.join()
            t2.join(timeout=BRIDGE_JOIN_TIMEOUT)
        finally:
            self._shutdown_pair(client_sock, upstream_sock)

    @staticmethod
    def _shutdown_pair(*socks: socket.socket):
        """Half-close both legs so any blocked recv()/sendall() returns."""
        for sock in socks:
            if sock is None:
                continue
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
    
    def _find_nic_ip(self, link_name: str) -> Optional[str]:
        """Find the IP for a named link."""
        if self.lb.health_monitor:
            links = self.lb.health_monitor.get_links()
            for link in links.values():
                if link.name == link_name:
                    return link.ip_address
        return None


def test_load_balancer():
    """Test the load balancer."""
    print("=" * 60)
    print("LinkFusion - Load Balancer Test")
    print("=" * 60)
    
    monitor = HealthMonitor()
    monitor.discover_and_init()
    monitor.start()
    
    balancer = LoadBalancer(health_monitor=monitor)
    
    def on_flow_assigned(rule):
        print(f"Flow assigned: {rule.src_ip}:{rule.src_port} -> "
              f"{rule.dst_ip}:{rule.dst_port} [{rule.protocol}] "
              f"-> {rule.assigned_link}")
    
    balancer.on_flow_assigned(on_flow_assigned)
    balancer.start()
    
    test_flows = [
        ("192.168.1.100", 50000, "93.184.216.34", 80, "tcp"),
        ("192.168.1.100", 50001, "142.250.80.46", 443, "tcp"),
        ("192.168.1.100", 50002, "151.101.1.69", 443, "tcp"),
        ("192.168.1.100", 50003, "104.244.42.65", 443, "tcp"),
        ("192.168.1.100", 50004, "31.13.65.36", 443, "tcp"),
    ]
    
    print("\nAssigning test flows:")
    for flow in test_flows:
        link = balancer.assign_flow(*flow)
        print(f"  {flow[0]}:{flow[1]} -> {flow[2]}:{flow[3]} [{flow[4]}] "
              f"-> {link}")
    
    print("\nFlows per link:")
    for link, count in balancer.get_flows_per_link().items():
        print(f"  {link}: {count} flows")
    
    balancer.stop()
    monitor.stop()
    
    print("\n" + "=" * 60)
    print("Load balancer test complete")
    print("=" * 60)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    test_load_balancer()
