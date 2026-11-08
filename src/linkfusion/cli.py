"""
LinkFusion CLI - Command-line interface for the downloader.
"""

import argparse
import logging
import sys
import time
import os
import threading

from linkfusion import session
from linkfusion.downloader import ParallelDownloader
from linkfusion.health import HealthMonitor
from linkfusion.balancer import LoadBalancer, SOCKS5Proxy
from linkfusion.nic import NICDiscovery


def _glyph(ch: str, fallback: str) -> str:
    """Return ch if this console can encode it, else an ASCII stand-in.

    A Windows console inherits the system code page and a redirected stdout
    inherits the locale encoding, so neither is guaranteed to encode a block
    character. The UnicodeEncodeError used to be raised from inside the
    progress callback, which meant a download on a cp1252 console died while
    printing its own progress bar.
    """
    encoding = getattr(sys.stdout, "encoding", None) or "ascii"
    try:
        ch.encode(encoding)
        return ch
    except (UnicodeEncodeError, LookupError, ValueError):
        return fallback


# Resolved once: sys.stdout's encoding does not change while we run.
BAR_FULL = _glyph("█", "#")     # filled part of the progress bar
BAR_EMPTY = _glyph("░", ".")    # remaining part
CHECK = _glyph("✓", "*")        # completed marker
CROSS = _glyph("✗", "!")        # failed marker


def setup_logging(verbose: bool = False):
    level = logging.DEBUG if verbose else logging.INFO
    # Log messages are free to contain anything, and a console that cannot
    # encode one makes logging print a 'Logging error' traceback per record.
    # Substituting the character keeps the log readable. A URL or filename is
    # printed too, so stdout needs the same treatment: dying while reporting
    # a download is worse than showing a question mark. (In the windowed
    # build there is no console at all, hence the guards.)
    for stream, errors in ((sys.stderr, "backslashreplace"),
                           (sys.stdout, "replace")):
        try:
            if stream is not None:
                stream.reconfigure(errors=errors)
        except (AttributeError, OSError, ValueError):
            pass
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


def cmd_list_nics(args):
    """List available network interfaces."""
    interfaces = NICDiscovery.get_interfaces()
    
    if not interfaces:
        print("No network interfaces found.")
        return
    
    print(f"\n{'Name':<20} {'IP Address':<18} {'Status':<8} {'MAC Address'}")
    print("-" * 75)
    
    for iface in interfaces:
        name = iface.get("name", "Unknown")[:18]
        ip = iface.get("ip_address", "N/A")
        status = iface.get("status", "Unknown")
        mac = iface.get("mac", "N/A")
        print(f"{name:<20} {ip:<18} {status:<8} {mac}")
    
    print()


def cmd_download(args):
    """Download a file using parallel segmented downloading."""
    url = args.url
    output = args.output
    
    if not output:
        # Default: save to current directory with original filename
        from urllib.parse import urlparse, unquote
        parsed = urlparse(url)
        filename = os.path.basename(unquote(parsed.path)) or "download"
        output = os.path.join(os.getcwd(), filename)
    
    print(f"\nLinkFusion - Parallel Downloader")
    print(f"{'=' * 50}")
    print(f"URL: {url}")
    print(f"Output: {output}")
    print()
    
    # Setup
    monitor = HealthMonitor()
    monitor.discover_and_init()
    
    links = monitor.get_usable_links()
    print(f"Available links: {len(links)}")
    for link in links:
        print(f"  - {link.name}: {link.ip_address}")
    print()
    
    if not links:
        print("Error: No usable network interfaces found.")
        sys.exit(1)
    
    # Create downloader
    downloader = ParallelDownloader(health_monitor=monitor)
    task = downloader.create_task(url, output)
    
    # Progress display
    last_progress = -1
    
    def on_progress(t):
        nonlocal last_progress
        progress_pct = t.progress * 100
        
        # Only update every 1% to reduce spam
        if int(progress_pct) != last_progress:
            last_progress = int(progress_pct)
            
            bar_len = 40
            filled = int(bar_len * t.progress)
            bar = BAR_FULL * filled + BAR_EMPTY * (bar_len - filled)
            
            downloaded = t.total_downloaded / (1024 * 1024)
            total = t.total_size / (1024 * 1024)
            speed = t.combined_throughput / (1024 * 1024)
            eta = t.eta
            
            print(f"\r[{bar}] {progress_pct:5.1f}% | "
                  f"{downloaded:8.2f}/{total:8.2f} MB | "
                  f"{speed:6.2f} MB/s | ETA: {eta:.0f}s", end="", flush=True)
    
    def on_complete(t):
        print(f"\n\n{'=' * 50}")
        print(f"Download Complete!")
        print(f"  File: {t.save_path}")
        print(f"  Size: {t.total_size / (1024*1024):.2f} MB")
        print(f"  Time: {t.elapsed_time:.1f}s")
        print(f"  Avg Speed: {t.combined_throughput / (1024*1024):.2f} MB/s")
        print(f"  Chunks: {len(t.chunks)}")
        
        for chunk in t.chunks:
            status = CHECK if chunk.is_complete else CROSS
            size = chunk.downloaded_bytes / (1024 * 1024)
            print(f"    {status} {chunk.link_name}: {size:.2f} MB")
    
    def on_error(t, error):
        print(f"\n\nDownload failed: {error}")
        sys.exit(1)
    
    downloader.on_progress(on_progress)
    downloader.on_complete(on_complete)
    downloader.on_error(on_error)
    
    # Start download
    downloader.run(task)
    
    # Wait for completion
    while task.status not in ("complete", "failed", "cancelled"):
        try:
            time.sleep(0.5)
        except KeyboardInterrupt:
            # Ctrl+C means "stop", not "throw away everything that came down".
            # The partial file and its progress record stay where they are, so
            # re-running the same command continues from here rather than
            # starting a 40 GB download again.
            print("\n\nStopping download...")
            downloader.cancel(task, delete_file=False)
            print(f"Kept what was downloaded in "
                  f"{session.part_path_for(task.save_path)}")
            print("Re-run the same command to continue from here.")
            break


def cmd_monitor(args):
    """Monitor network interfaces in real-time."""
    duration = args.duration
    
    monitor = HealthMonitor()
    monitor.discover_and_init()
    
    def on_update(links):
        os.system("cls" if os.name == "nt" else "clear")
        print("LinkFusion - Interface Monitor")
        print("=" * 70)
        
        for name, link in links.items():
            print(f"\n  {link.name} ({link.ip_address})")
            print(f"    State: {link.state.value.upper()}")
            print(f"    Latency: {link.avg_latency:.1f}ms" if link.avg_latency != float('inf') else "    Latency: N/A")
            print(f"    Packet Loss: {link.packet_loss:.1f}%")
            throughput_str = link._format_throughput(link.est_throughput)
            print(f"    Throughput: {throughput_str}")
        
        print(f"\n  Press Ctrl+C to stop (running for {duration}s)")
    
    monitor.on_update(on_update)
    monitor.start()
    
    try:
        for i in range(duration):
            if not monitor._running:
                break
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        monitor.stop()


def cmd_proxy(args):
    """Run the SOCKS5 proxy for multi-WAN load balancing."""
    port = args.port
    
    print(f"\nLinkFusion - SOCKS5 Proxy")
    print(f"{'=' * 50}")
    print(f"Starting proxy on 127.0.0.1:{port}")
    print(f"Configure browsers/apps to use SOCKS5 proxy at 127.0.0.1:{port}")
    print(f"Press Ctrl+C to stop\n")
    
    monitor = HealthMonitor()
    monitor.discover_and_init()
    monitor.start()
    
    balancer = LoadBalancer(health_monitor=monitor)
    balancer.start()
    
    proxy = SOCKS5Proxy(load_balancer=balancer, port=port)
    proxy.start()
    
    # Print status periodically
    def print_status():
        while True:
            try:
                time.sleep(5)
                flows = balancer.get_flows_per_link()
                if flows:
                    print("  Active flows:", ", ".join(f"{k}: {v}" for k, v in flows.items()))
            except Exception:
                break
    
    status_thread = threading.Thread(target=print_status, daemon=True)
    status_thread.start()
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping proxy...")
    finally:
        proxy.stop()
        balancer.stop()
        monitor.stop()


def main():
    parser = argparse.ArgumentParser(
        prog="linkfusion",
        description="LinkFusion - Multi-Connection Internet Accelerator",
    )
    
    subparsers = parser.add_subparsers(dest="command", help="Available commands")
    
    # List NICs
    nic_parser = subparsers.add_parser("nics", help="List network interfaces")
    nic_parser.set_defaults(func=cmd_list_nics)
    
    # Download
    dl_parser = subparsers.add_parser("download", help="Download with parallel connections")
    dl_parser.add_argument("url", help="URL to download")
    dl_parser.add_argument("-o", "--output", help="Output file path")
    dl_parser.set_defaults(func=cmd_download)
    
    # Monitor
    mon_parser = subparsers.add_parser("monitor", help="Monitor interfaces")
    mon_parser.add_argument("-d", "--duration", type=int, default=60,
                           help="Monitor duration in seconds (default: 60)")
    mon_parser.set_defaults(func=cmd_monitor)
    
    # Proxy
    proxy_parser = subparsers.add_parser("proxy", help="Run SOCKS5 proxy for load balancing")
    proxy_parser.add_argument("-p", "--port", type=int, default=1080,
                             help="Proxy port (default: 1080)")
    proxy_parser.set_defaults(func=cmd_proxy)
    
    # Global options
    parser.add_argument("-v", "--verbose", action="store_true", help="Verbose output")
    
    args = parser.parse_args()
    setup_logging(args.verbose if hasattr(args, 'verbose') else False)
    
    if args.command:
        args.func(args)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
