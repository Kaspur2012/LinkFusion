"""
Phase 0 coexistence: the BondLink Wintun adapter must never appear as a
LinkFusion link, and the throughput-probe default must be gentle
(300 s) so it does not burn metered data.

Run:  python tests\\test_bondlink_discovery.py
"""

import json
import os
import socket
import subprocess
import sys
import types
import unittest
from collections import namedtuple
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from linkfusion import nic  # noqa: E402
from linkfusion.health import HealthMonitor  # noqa: E402
from linkfusion.models import LinkState, LinkStatus  # noqa: E402

_saddr = namedtuple("saddr", ["family", "address", "netmask", "broadcast", "ptp", "mac"])


def _ipv4(ip):
    return _saddr(socket.AF_INET, ip, None, None, None, None)


class _FakeStat(types.SimpleNamespace):
    isup = True
    speed = 1000


class BondlinkAdapterFilterTest(unittest.TestCase):
    def test_matches_by_name(self):
        self.assertTrue(nic._is_bondlink_adapter("BondLink"))
        self.assertTrue(nic._is_bondlink_adapter("bondlink"))

    def test_matches_by_description(self):
        self.assertTrue(nic._is_bondlink_adapter("Wintun", "BondLink Tunnel"))

    def test_matches_by_tunnel_subnet(self):
        self.assertTrue(nic._is_bondlink_adapter("NIC-10.77.0.2", "", "10.77.0.2"))

    def test_keeps_real_links(self):
        self.assertFalse(nic._is_bondlink_adapter("Wi-Fi 2", "", "172.20.20.20"))
        self.assertFalse(nic._is_bondlink_adapter("Ethernet 2", "", "192.168.117.2"))
        self.assertFalse(nic._is_bondlink_adapter("Wi-Fi 2", "", "10.0.0.5"))

    def test_keeps_other_10_77_addresses(self):
        # Only the 10.77.0.0/24 tunnel subnet is BondLink's; a real
        # network at 10.77.5.x must stay visible.
        self.assertFalse(nic._is_bondlink_adapter("Ethernet 2", "", "10.77.5.20"))

    def test_powershell_discovery_drops_bondlink(self):
        adapters = json.dumps([
            {"Name": "BondLink", "InterfaceDescription": "BondLink",
             "InterfaceIndex": 5, "MacAddress": "", "Status": "Up",
             "LinkSpeed": "100 Mbps"},
            {"Name": "Wi-Fi 2", "InterfaceDescription": "Intel Wi-Fi",
             "InterfaceIndex": 2, "MacAddress": "AA", "Status": "Up",
             "LinkSpeed": "54 Mbps"},
        ])
        ips = json.dumps([
            {"InterfaceIndex": 5, "IPAddress": "10.77.0.2", "PrefixLength": 24},
            {"InterfaceIndex": 2, "IPAddress": "172.20.20.20", "PrefixLength": 24},
        ])
        calls = iter([subprocess.CompletedProcess([], 0, adapters, ""),
                      subprocess.CompletedProcess([], 0, ips, "")])
        with patch.object(nic.subprocess, "run", lambda *a, **k: next(calls)):
            got = nic.NICDiscovery._powershell_discovery()
        self.assertEqual([(i["name"], i["ip_address"]) for i in got],
                         [("Wi-Fi 2", "172.20.20.20")])

    def test_socket_discovery_drops_bondlink(self):
        info = [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.77.0.2", 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("172.20.20.20", 0)),
        ]
        with patch.object(nic.socket, "gethostname", lambda: "HOST"), \
                patch.object(nic.socket, "getaddrinfo", lambda *a, **k: info):
            got = nic.NICDiscovery._socket_discovery()
        self.assertEqual([i["ip_address"] for i in got], ["172.20.20.20"])

    def test_psutil_discovery_drops_bondlink(self):
        fake_addrs = {
            "BondLink": [_ipv4("10.77.0.2")],
            "Wi-Fi 2": [_ipv4("172.20.20.20")],
        }
        fake_stats = {name: _FakeStat() for name in fake_addrs}
        fake_psutil = types.SimpleNamespace(
            net_if_addrs=lambda: fake_addrs, net_if_stats=lambda: fake_stats)
        with patch.dict("sys.modules", {"psutil": fake_psutil}):
            got = nic.NICDiscovery._psutil_discovery()
        self.assertEqual([i["name"] for i in got], ["Wi-Fi 2"])


class ThroughputDefaultTest(unittest.TestCase):
    def test_default_throughput_interval_is_300s(self):
        monitor = HealthMonitor()
        self.assertEqual(monitor.throughput_interval, 300.0)


def _link(name, est_throughput=0.0):
    return LinkStatus(name=name, ip_address="172.20.20.20", state=LinkState.UP,
                      est_throughput=est_throughput)


class ThroughputDueTest(unittest.TestCase):
    def test_measured_link_waits_full_interval(self):
        monitor = HealthMonitor()
        measured = _link("Wi-Fi 2", est_throughput=1000.0)
        self.assertEqual(monitor._throughput_due([measured], {"Wi-Fi 2": 900.0}, 1000.0), [])

    def test_unmeasured_link_due_after_30s(self):
        monitor = HealthMonitor()
        fresh = _link("Ethernet 2")
        self.assertEqual(monitor._throughput_due([fresh], {"Ethernet 2": 969.0}, 1000.0),
                         [fresh])

    def test_unmeasured_link_not_due_before_30s(self):
        monitor = HealthMonitor()
        fresh = _link("Ethernet 2")
        self.assertEqual(monitor._throughput_due([fresh], {"Ethernet 2": 990.0}, 1000.0), [])

    def test_never_probed_link_is_due(self):
        monitor = HealthMonitor()
        fresh = _link("Ethernet 2")
        self.assertEqual(monitor._throughput_due([fresh], {}, 1000.0), [fresh])

    def test_monitor_loop_probes_late_appearing_link(self):
        import threading
        import time

        monitor = HealthMonitor(check_interval=0.05, throughput_interval=300.0)
        dispatched = []
        monitor._dispatch_throughput_probes = lambda links: dispatched.extend(l.name for l in links)
        monitor._check_links_concurrent = lambda links: None
        from concurrent.futures import ThreadPoolExecutor
        monitor._probe_executor = ThreadPoolExecutor(max_workers=1)

        monitor._running = True
        monitor._stop_event.clear()
        thread = threading.Thread(target=monitor._monitor_loop, daemon=True)
        thread.start()
        try:
            # Link appears after the loop is already running.
            time.sleep(0.2)
            with monitor._lock:
                monitor._links["Ethernet 2"] = _link("Ethernet 2")
            deadline = time.time() + 5
            while time.time() < deadline and "Ethernet 2" not in dispatched:
                time.sleep(0.05)
        finally:
            monitor.stop()
        self.assertIn("Ethernet 2", dispatched)


if __name__ == "__main__":
    unittest.main()
