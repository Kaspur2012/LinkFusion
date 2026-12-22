"""Phase 0 live bypass check (manual, not part of the suite).

With BondLink connected, run a LinkFusion CLI download and verify:
  1. both physical NIC byte counters rise,
  2. bondd.log gains no localflow lines for the download server's IP.
"""
import os
import socket
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

import psutil

LOG = r"C:\ProgramData\BondLink\bondd.log"
URL = "https://cdimage.debian.org/debian-cd/current/amd64/iso-cd/debian-13.8.0-amd64-netinst.iso"


def counters():
    return {k: v.bytes_recv for k, v in psutil.net_io_counters(pernic=True).items()}


def log_lines():
    with open(LOG, "r", encoding="utf-8", errors="replace") as fh:
        return fh.readlines()


def main():
    import datetime
    print("check started:", datetime.datetime.now().isoformat())
    before = counters()
    before_log = log_lines()
    server_ips = {info[4][0] for info in socket.getaddrinfo("cdimage.debian.org", 443, socket.AF_INET)}
    print("server IPs:", sorted(server_ips))
    print("counters before:", {k: before[k] for k in ("Wi-Fi 2", "Ethernet 2") if k in before})

    out = r"D:\dsh\REA\bondlink\bin\lf-bypass-check.bin"
    if os.path.exists(out):
        os.remove(out)
    proc = subprocess.Popen(
        [sys.executable, r"D:\pi_project\LinkFusion\main.py", "--cli", "download", URL, "-o", out],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        out_text, err_text = proc.communicate(timeout=30)
        print("download exit:", proc.returncode)
        print(out_text[-1200:])
        if proc.returncode != 0:
            print("STDERR:", err_text[-800:])
    except subprocess.TimeoutExpired:
        proc.kill()
        out_text, err_text = proc.communicate()
        print("download still running after 30 s (killed for the check)")
        print(out_text[-1200:])

    after = counters()
    for name in ("Wi-Fi 2", "Ethernet 2"):
        delta = after.get(name, 0) - before.get(name, 0)
        print(f"{name}: +{delta:,} bytes received")

    new_log = log_lines()[len(before_log):]
    print(f"new bondd.log lines: {len(new_log)}")
    for ln in new_log:
        if "localflow: tcp" in ln:
            print("  tcp:", ln.strip())
    hits = [ln for ln in new_log if "localflow:" in ln and any(ip in ln for ip in server_ips)]
    print(f"localflow hits for server: {len(hits)}")
    print("RESULT:", "BYPASS OK" if (after.get("Wi-Fi 2", 0) > before.get("Wi-Fi 2", 0)
                                       and after.get("Ethernet 2", 0) > before.get("Ethernet 2", 0)
                                       and not hits) else "BYPASS FAILED")


if __name__ == "__main__":
    main()
