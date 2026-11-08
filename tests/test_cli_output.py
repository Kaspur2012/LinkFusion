"""
CLI console-output tests: printing a progress bar must never be the thing
that kills a download.

A Windows console inherits the system code page and a redirected stdout
inherits the locale encoding, so neither is guaranteed to be able to encode a
block-drawing character. The fix resolves the glyphs against the console that
is actually attached and substitutes ASCII when it cannot.

Run:  python tests\\test_cli_output.py
"""

import io
import logging
import os
import sys
import types
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

import linkfusion.cli as cli  # noqa: E402


def stream(encoding):
    """A stdout stand-in that encodes exactly like the given code page."""
    return io.TextIOWrapper(io.BytesIO(), encoding=encoding, errors="strict")


class GlyphFallbackTest(unittest.TestCase):
    def test_falls_back_when_the_console_cannot_encode_it(self):
        with patch.object(sys, "stdout", stream("cp1252")):
            self.assertEqual(cli._glyph("█", "#"), "#")
            self.assertEqual(cli._glyph("✓", "*"), "*")

    def test_keeps_the_glyph_on_a_utf8_console(self):
        with patch.object(sys, "stdout", stream("utf-8")):
            self.assertEqual(cli._glyph("█", "#"), "█")
            self.assertEqual(cli._glyph("✓", "*"), "✓")

    def test_survives_a_stdout_with_no_encoding(self):
        """pythonw.exe leaves sys.stdout as None."""
        with patch.object(sys, "stdout", None):
            self.assertEqual(cli._glyph("█", "#"), "#")

    def test_the_progress_line_renders_on_a_cp1252_console(self):
        """The exact print that used to raise UnicodeEncodeError mid-download."""
        with patch.object(sys, "stdout", stream("cp1252")) as out:
            full = cli._glyph("█", "#")
            empty = cli._glyph("░", ".")
            bar_len = 40
            filled = int(bar_len * 0.4)
            bar = full * filled + empty * (bar_len - filled)
            print(f"\r[{bar}] {40.0:5.1f}% | speed 1.2 MB/s", file=out, end="")
            out.flush()
            written = out.buffer.getvalue().decode("cp1252")
        self.assertIn("[#####", written)
        self.assertNotIn("\u2588", written)


class SetupLoggingTest(unittest.TestCase):
    def setUp(self):
        # setup_logging() configures the root logger against whatever stream is
        # patched in; put the process's logging back afterwards.
        self._root_handlers = list(logging.getLogger().handlers)

    def tearDown(self):
        root = logging.getLogger()
        for handler in list(root.handlers):
            if handler not in self._root_handlers:
                root.removeHandler(handler)
                handler.close()

    def test_reconfiguring_a_plain_stream_does_not_raise(self):
        class NoReconfigure:
            pass

        with patch.object(sys, "stdout", NoReconfigure()), \
                patch.object(sys, "stderr", NoReconfigure()):
            cli.setup_logging()          # must not blow up on a weird stdout

    def test_logging_to_a_limited_console_substitutes_instead_of_failing(self):
        """A log line the console cannot encode used to print a 'Logging
        error' traceback instead of the message."""
        err = stream("cp1252")
        logger = logging.getLogger("linkfusion.cli.test")
        handler = logging.StreamHandler(err)
        logger.addHandler(handler)
        logger.propagate = False
        try:
            with patch.object(sys, "stderr", err), \
                    patch.object(sys, "stdout", stream("cp1252")):
                cli.setup_logging()          # reconfigures the patched stderr
            # U+2588 is the block character: cp1252 has no byte for it.
            logger.warning("segment \u2588 complete")
            err.flush()
            written = err.buffer.getvalue().decode("cp1252")
        finally:
            logger.removeHandler(handler)
            err.close()
        self.assertIn("segment", written)
        self.assertIn("complete", written)
        self.assertNotIn("\u2588", written)
        self.assertIn("\\u2588", written)


class StopTheDownloadTest(unittest.TestCase):
    """Ctrl+C on a download must stop it without eating what came down.

    The interrupt handler called cancel() with its default argument, and that
    default deletes the partial file: one keypress cost 30 GB of a 40 GB
    download, silently, with no way back except starting over.
    """

    def setUp(self):
        self.cancelled = []
        self._orig = (cli.HealthMonitor, cli.ParallelDownloader)

        class FakeTask:
            url = "http://example.invalid/big.bin"
            save_path = r"C:\downloads\big.bin"
            status = "downloading"

        outer = self

        class FakeMonitor:
            def discover_and_init(self):
                pass

            def get_usable_links(self):
                return [types.SimpleNamespace(name="Ethernet 2",
                                              ip_address="192.168.117.2")]

        class FakeDownloader:
            def __init__(self, *args, **kwargs):
                pass

            def create_task(self, url, output):
                return FakeTask()

            def on_progress(self, cb):
                pass

            def on_complete(self, cb):
                pass

            def on_error(self, cb):
                pass

            def run(self, task):
                pass

            def cancel(self, task, delete_file=True):
                outer.cancelled.append(delete_file)
                task.status = "cancelled"

        cli.HealthMonitor = lambda *a, **k: FakeMonitor()
        cli.ParallelDownloader = FakeDownloader
        self.addCleanup(self._restore)

    def _restore(self):
        cli.HealthMonitor, cli.ParallelDownloader = self._orig

    def test_ctrl_c_keeps_the_bytes_and_says_where_they_are(self):
        args = types.SimpleNamespace(url="http://example.invalid/big.bin",
                                     output=r"C:\downloads\big.bin")
        out = stream("utf-8")
        with patch.object(sys, "stdout", out), \
                patch.object(cli.time, "sleep", side_effect=KeyboardInterrupt):
            cli.cmd_download(args)         # interrupted on the first wait
        out.flush()
        written = out.buffer.getvalue().decode("utf-8")

        self.assertEqual(self.cancelled, [False],
                         "Ctrl+C deleted the partial file")
        self.assertIn("big.bin.linkfusion.part", written,
                      "the download stopped without saying what it kept")


if __name__ == "__main__":
    unittest.main(verbosity=2)
