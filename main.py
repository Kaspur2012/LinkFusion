#!/usr/bin/env python3
"""
LinkFusion - Multi-Connection Internet Accelerator

A Windows application that combines multiple internet connections
for faster aggregate throughput through:
1. Parallel segmented downloading (HTTP Range requests)
2. Multi-WAN load balancing via SOCKS5 proxy

Usage:
    python main.py                        # Launch GUI
    python main.py --cli <command> ...    # Launch CLI (args after --cli are
                                          # forwarded, e.g. --cli nics)
    python main.py --test                 # Run tests
"""

import sys
import os
import logging

# Set up paths for PyInstaller
if getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'):
    # Running as PyInstaller bundle
    bundle_dir = sys._MEIPASS
    sys.path.insert(0, bundle_dir)

    # Point Qt at platform plugins (qwindows.dll)
    plugin_path = os.path.join(bundle_dir, 'PyQt6', 'Qt6', 'plugins')
    if os.path.isdir(plugin_path):
        os.environ['QT_QPA_PLATFORM_PLUGIN_PATH'] = plugin_path
else:
    # Running in development
    base_dir = os.path.dirname(os.path.abspath(__file__))
    src_dir = os.path.join(base_dir, 'src')
    if os.path.isdir(src_dir):
        sys.path.insert(0, src_dir)


def setup_logging(verbose=False):
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


def main():
    import argparse
    
    parser = argparse.ArgumentParser(description="LinkFusion - Multi-Connection Accelerator")
    parser.add_argument("--cli", nargs=argparse.REMAINDER, metavar="ARGS", default=None,
                        help="Use CLI mode. Everything after --cli is forwarded to the "
                             "LinkFusion CLI (e.g. --cli nics, --cli download URL)")
    parser.add_argument("--test", action="store_true", help="Run tests")
    parser.add_argument("--verbose", "-v", action="store_true", help="Verbose output")

    args = parser.parse_args()

    if args.cli is not None:
        # CLI mode — hand everything after --cli to linkfusion.cli, which
        # parses sys.argv and sets up its own logging.
        from linkfusion.cli import main as cli_main
        saved_argv = sys.argv
        sys.argv = [saved_argv[0]] + list(args.cli)
        try:
            cli_main()
        finally:
            sys.argv = saved_argv
        return

    setup_logging(args.verbose)

    if args.test:
        # Run component tests
        from linkfusion.nic import test_nic_binding
        
        print("Running LinkFusion tests...\n")
        test_nic_binding()
        print("\nTests complete!")
        return
    
    # GUI mode (default)
    try:
        from linkfusion.gui.main_window import run_gui
        run_gui()
    except ImportError as e:
        print(f"GUI not available: {e}")
        print("Install PyQt6: pip install PyQt6")
        print("Or use CLI mode: python main.py --cli")
        sys.exit(1)


if __name__ == "__main__":
    main()
