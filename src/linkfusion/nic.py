"""
NIC Discovery and Socket Binding Module

Discovers network interfaces and provides socket binding to specific NICs.
Uses `requests` with source-IP binding for HTTP(S) requests through specific interfaces.
"""

import socket
import subprocess
import json
import logging
from typing import List, Optional, Dict

import requests
from requests.adapters import HTTPAdapter

logger = logging.getLogger(__name__)


class SourceIPAdapter(HTTPAdapter):
    """
    HTTPAdapter that binds outgoing connections to a specific source IP.
    This forces traffic through the NIC that owns that IP address.
    """
    
    def __init__(self, source_ip: str, **kwargs):
        self.source_ip = source_ip
        super().__init__(**kwargs)
    
    def init_poolmanager(self, *args, **kwargs):
        kwargs["source_address"] = (self.source_ip, 0)
        super().init_poolmanager(*args, **kwargs)
    
    def proxy_manager_for(self, *args, **kwargs):
        kwargs["source_address"] = (self.source_ip, 0)
        return super().proxy_manager_for(*args, **kwargs)


def _make_session(nic_ip: str) -> requests.Session:
    """Create a requests Session bound to a specific NIC IP."""
    session = requests.Session()
    session.mount("http://", SourceIPAdapter(nic_ip))
    session.mount("https://", SourceIPAdapter(nic_ip))
    return session


def _is_bondlink_adapter(name: str, description: str = "", ip: str = "") -> bool:
    """True for the BondLink tunnel adapter (name "BondLink", 10.77.0.0/24).

    BondLink's Wintun adapter would otherwise appear as a third link
    that reuses the same physical connections, so discovery drops it
    everywhere.
    """
    haystack = f"{name} {description}".lower()
    if "bondlink" in haystack:
        return True
    return ip.startswith("10.77.0.")


class NICDiscovery:
    """Discovers and manages network interfaces on Windows."""

    @staticmethod
    def get_interfaces() -> List[Dict]:
        """
        Get all network interfaces using psutil (fast, no subprocess).
        Falls back to PowerShell if psutil is unavailable.
        """
        try:
            return NICDiscovery._psutil_discovery()
        except Exception:
            pass
        
        # Fallback to PowerShell
        try:
            return NICDiscovery._powershell_discovery()
        except Exception as e:
            logger.error(f"PowerShell discovery failed: {e}")
            return NICDiscovery._socket_discovery()
    
    @staticmethod
    def _psutil_discovery() -> List[Dict]:
        """Fast interface discovery using psutil (no subprocess)."""
        import psutil
        
        interfaces = []
        addrs = psutil.net_if_addrs()
        stats = psutil.net_if_stats()
        
        for name, addr_list in addrs.items():
            ipv4_addr = ""
            mac = ""
            
            for addr in addr_list:
                if addr.family == socket.AF_INET:
                    ip = addr.address
                    # Skip loopback and link-local addresses
                    if ip.startswith("127.") or ip.startswith("169.254."):
                        continue
                    ipv4_addr = ip
                elif addr.family == 26 or addr.family == socket.AF_LINK:
                    mac = addr.address
            
            if _is_bondlink_adapter(name, "", ipv4_addr):
                continue

            is_up = stats[name].isup if name in stats else False
            speed = stats[name].speed if name in stats else 0

            interfaces.append({
                "name": name,
                "description": name,
                "index": 0,
                "mac": mac,
                "status": "up" if is_up else "down",
                "link_speed": speed,
                "ip_address": ipv4_addr,
            })
        
        return interfaces
    
    @staticmethod
    def _powershell_discovery() -> List[Dict]:
        """Interface discovery via PowerShell."""
        interfaces = []
        
        adapter_result = subprocess.run(
            [
                "powershell", "-NoProfile", "-Command",
                "Get-NetAdapter | Where-Object {$_.Status -eq 'Up'} | "
                "Select-Object Name, InterfaceDescription, InterfaceIndex, "
                "MacAddress, Status, LinkSpeed | "
                "ConvertTo-Json -Depth 3"
            ],
            capture_output=True, text=True, timeout=10
        )
        
        if adapter_result.returncode == 0 and adapter_result.stdout.strip():
            adapters = json.loads(adapter_result.stdout)
            if not isinstance(adapters, list):
                adapters = [adapters]
            
            ip_result = subprocess.run(
                [
                    "powershell", "-NoProfile", "-Command",
                    "Get-NetIPAddress -AddressFamily IPv4 | "
                    "Where-Object {$_.PrefixOrigin -ne 'WellKnown'} | "
                    "Select-Object InterfaceIndex, IPAddress, PrefixLength | "
                    "ConvertTo-Json -Depth 3"
                ],
                capture_output=True, text=True, timeout=10
            )
            
            ip_map = {}
            if ip_result.returncode == 0 and ip_result.stdout.strip():
                ips = json.loads(ip_result.stdout)
                if not isinstance(ips, list):
                    ips = [ips]
                for ip_info in ips:
                    idx = ip_info.get("InterfaceIndex")
                    if idx:
                        ip_map[idx] = ip_info.get("IPAddress", "")
            
            for adapter in adapters:
                idx = adapter.get("InterfaceIndex", 0)
                if _is_bondlink_adapter(adapter.get("Name", ""),
                                         adapter.get("InterfaceDescription", ""),
                                         ip_map.get(idx, "")):
                    continue
                interfaces.append({
                    "name": adapter.get("Name", ""),
                    "description": adapter.get("InterfaceDescription", ""),
                    "index": idx,
                    "mac": adapter.get("MacAddress", ""),
                    "status": adapter.get("Status", ""),
                    "link_speed": adapter.get("LinkSpeed", 0),
                    "ip_address": ip_map.get(idx, ""),
                })
        
        return interfaces
    
    @staticmethod
    def _socket_discovery() -> List[Dict]:
        """Fallback: discover interfaces using socket operations."""
        interfaces = []
        hostname = socket.gethostname()
        
        try:
            addr_info = socket.getaddrinfo(hostname, None, socket.AF_INET)
            seen_ips = set()
            
            for family, socktype, proto, canonname, sockaddr in addr_info:
                ip = sockaddr[0]
                if ip in seen_ips or ip.startswith("127.") or _is_bondlink_adapter("", "", ip):
                    continue
                seen_ips.add(ip)
                
                interfaces.append({
                    "name": f"NIC-{ip}",
                    "description": f"Interface with IP {ip}",
                    "index": 0,
                    "mac": "",
                    "status": "up",
                    "link_speed": 0,
                    "ip_address": ip,
                })
        except Exception as e:
            logger.error(f"Socket discovery failed: {e}")
        
        return interfaces
    
    @staticmethod
    def get_default_gateway() -> str:
        """Get the default gateway IP address."""
        try:
            result = subprocess.run(
                ["powershell", "-NoProfile", "-Command",
                 "(Get-NetRoute -DestinationPrefix '0.0.0.0/0' | Select-Object -First 1).NextHop"],
                capture_output=True, text=True, timeout=10
            )
            if result.returncode == 0:
                return result.stdout.strip()
        except Exception as e:
            logger.error(f"Error getting default gateway: {e}")
        return "0.0.0.0"


class SocketBinder:
    """
    Binds HTTP requests to specific network interfaces using requests.Session
    with source-IP binding. Supports both HTTP and HTTPS.
    """
    
    @staticmethod
    def create_bound_socket(nic_ip: str, family: int = socket.AF_INET, 
                            socktype: int = socket.SOCK_STREAM) -> socket.socket:
        """
        Create a raw socket bound to a specific NIC.
        Used for low-level operations (ping, proxy upstream).
        """
        sock = socket.socket(family, socktype)
        try:
            if family == socket.AF_INET:
                sock.bind((nic_ip, 0))
            logger.debug(f"Socket bound to NIC IP: {nic_ip}")
        except OSError as e:
            logger.error(f"Failed to bind socket to {nic_ip}: {e}")
            raise
        return sock
    
    @staticmethod
    def http_get_with_nic(nic_ip: str, url: str, timeout: int = 30,
                          headers: Optional[Dict] = None) -> bytes:
        """
        Perform an HTTP(S) GET request through a specific NIC.
        Uses requests.Session with source-IP binding — supports TLS.
        """
        session = _make_session(nic_ip)
        try:
            resp = session.get(url, timeout=timeout, headers=headers or {}, stream=False)
            resp.raise_for_status()
            return resp.content
        finally:
            session.close()
    
    @staticmethod
    def http_head_with_nic(nic_ip: str, url: str, timeout: int = 10) -> Dict:
        """
        Perform an HTTP(S) HEAD request through a specific NIC.
        Returns dict with status_code, headers, content_length, accept_ranges.
        """
        session = _make_session(nic_ip)
        try:
            resp = session.head(url, timeout=timeout, allow_redirects=True)
            content_length = 0
            try:
                content_length = int(resp.headers.get("content-length", 0))
            except ValueError:
                pass
            accept_ranges = resp.headers.get("accept-ranges", "").lower() == "bytes"
            
            return {
                "status_code": resp.status_code,
                "headers": dict(resp.headers),
                "content_length": content_length,
                "accept_ranges": accept_ranges,
            }
        finally:
            session.close()
    
    @staticmethod
    def http_range_get_with_nic(nic_ip: str, url: str, start: int, end: int,
                                 timeout: int = 60,
                                 callback=None) -> bytes:
        """
        Perform an HTTP(S) GET with Range header through a specific NIC.
        Uses streaming to report accurate progress (body bytes only, no headers).
        """
        session = _make_session(nic_ip)
        try:
            resp = session.get(
                url,
                timeout=timeout,
                headers={"Range": f"bytes={start}-{end}"},
                stream=True,
            )
            resp.raise_for_status()
            
            # Collect body bytes only (no HTTP header overhead)
            data = bytearray()
            for chunk in resp.iter_content(chunk_size=65536):
                data.extend(chunk)
                if callback:
                    callback(len(data))
            
            return bytes(data)
        finally:
            session.close()


def test_nic_binding():
    """
    Proof-of-concept test: fetch the same URL over two different NICs
    and verify traffic goes out separate interfaces.
    """
    print("=" * 60)
    print("LinkFusion - NIC Binding Test")
    print("=" * 60)
    
    interfaces = NICDiscovery.get_interfaces()
    usable = [iface for iface in interfaces if iface.get("ip_address")]
    
    if len(usable) < 2:
        print(f"\nFound {len(usable)} usable interface(s). Need 2+ for bonding test.")
        for iface in usable:
            print(f"  - {iface['name']}: {iface['ip_address']}")
        print("\nNIC binding works with 1+ interfaces. "
              "Multiple interfaces needed for parallel downloads.")
        return
    
    print(f"\nFound {len(usable)} usable interfaces:")
    for i, iface in enumerate(usable[:4]):
        print(f"  {i+1}. {iface['name']}: {iface['ip_address']} "
              f"({iface.get('description', '')})")
    
    # Test binding — use source IP check instead of external service
    test_url = "https://httpbin.org/ip"
    results = []
    
    for iface in usable[:2]:
        nic_ip = iface["ip_address"]
        nic_name = iface["name"]
        print(f"\nFetching {test_url} via {nic_name} ({nic_ip})...")
        
        try:
            data = SocketBinder.http_get_with_nic(nic_ip, test_url, timeout=15)
            data_str = data.decode("utf-8", errors="replace").strip()
            print(f"  Response: {data_str[:200]}")
            results.append({"nic": nic_name, "ip": nic_ip, "success": True, "data": data_str})
        except Exception as e:
            print(f"  Error: {e}")
            results.append({"nic": nic_name, "ip": nic_ip, "success": False, "error": str(e)})
    
    # Also verify via local socket binding
    print("\nVerifying socket binding via getsockname():")
    for iface in usable[:2]:
        nic_ip = iface["ip_address"]
        sock = SocketBinder.create_bound_socket(nic_ip)
        local_addr = sock.getsockname()
        print(f"  {iface['name']}: bound to {local_addr[0]} (expected {nic_ip})")
        sock.close()
    
    print("\n" + "=" * 60)
    print("Test complete. Check your router or use Wireshark to verify")
    print("that requests went out different physical interfaces.")
    print("=" * 60)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    test_nic_binding()
