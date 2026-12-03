"""The record a download leaves beside its bytes, and the queue the app keeps.

Resume is a promise about bytes that are already on disk, so everything here is
about when that promise may be made and when it must be withdrawn. The tests
are written the other way round from the code: each one is a way a half-
downloaded file could be resumed wrongly, and says which of them the code
refuses.

Run:  python tests\\test_session.py
"""

import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from unittest import mock  # noqa: E402

import linkfusion.session as session  # noqa: E402
from linkfusion.session import (  # noqa: E402
    STATE_SUFFIX,
    STATE_VERSION,
    DownloadRecord,
    Store,
    merge_ranges,
    part_path_for,
    ranges_bytes,
    ranges_cover,
    state_path_for,
)


class RangeArithmeticTest(unittest.TestCase):
    def test_ranges_that_touch_become_one(self):
        """A download finishing its early segments in order is one range.

        The record is rewritten on every flush and read back on every start, so
        it has to stay small for a file with thousands of segments.
        """
        merged = merge_ranges([(0, 99), (100, 199), (200, 299)])
        self.assertEqual(merged, [(0, 299)])
        self.assertEqual(ranges_bytes(merged), 300)

    def test_overlapping_ranges_are_not_counted_twice(self):
        """Two links can be told the same span after a steal. Progress that
        adds up to more than the file is worse than progress that undercounts."""
        merged = merge_ranges([(0, 99), (50, 149)])
        self.assertEqual(merged, [(0, 149)])
        self.assertEqual(ranges_bytes(merged), 150)

    def test_a_gap_keeps_the_pieces_apart(self):
        merged = merge_ranges([(0, 99), (200, 299)])
        self.assertEqual(merged, [(0, 99), (200, 299)])
        self.assertEqual(ranges_bytes(merged), 200)

    def test_nonsense_ranges_are_dropped(self):
        """A negative or inverted span in a damaged file must not become a
        seek to a negative offset later."""
        self.assertEqual(merge_ranges([(-5, 3), (10, 4), (20, 20)]), [(20, 20)])

    def test_covered_means_inside_one_range_not_covered_in_total(self):
        """The seam is the whole difference.

        Two halves fetched by two links at two times are two pieces of evidence
        about the disk. A segment that straddles them was never written as one
        Range response, so the record does not vouch for its middle.
        """
        ranges = [(0, 99), (101, 199)]
        self.assertTrue(ranges_cover(ranges, 20, 80))
        self.assertTrue(ranges_cover(ranges, 101, 150))
        self.assertFalse(ranges_cover(ranges, 0, 199),
                         "byte 100 was never in any range")
        self.assertFalse(ranges_cover(ranges, 95, 105))
        self.assertFalse(ranges_cover([], 0, 0))


class _TempDir(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="lf-session-")
        self.save_path = os.path.join(self.dir, "model.gguf")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _write_state(self, payload):
        with open(state_path_for(self.save_path), "w", encoding="utf-8") as fh:
            json.dump(payload, fh)


class RecordFileTest(_TempDir):
    def _record(self, **kwargs):
        kwargs.setdefault("url", "http://host/model.gguf")
        kwargs.setdefault("save_path", self.save_path)
        kwargs.setdefault("total_size", 1000)
        kwargs.setdefault("ranges", [(0, 499)])
        return DownloadRecord(**kwargs)

    def test_a_record_survives_the_round_trip(self):
        record = self._record(etag='"abc"', last_modified="Tue, 01 Jan 2025 00:00:00 GMT")
        self.assertTrue(record.write())
        again = DownloadRecord.load_for(self.save_path)
        self.assertIsNotNone(again)
        self.assertEqual(again.url, record.url)
        self.assertEqual(again.total_size, 1000)
        self.assertEqual(again.etag, '"abc"')
        self.assertEqual(again.last_modified, record.last_modified)
        self.assertEqual(again.ranges, [(0, 499)])
        self.assertEqual(again.completed_bytes, 500)
        self.assertAlmostEqual(again.percent, 50.0)

    def test_the_record_lives_beside_the_file_it_describes(self):
        self._record().write()
        self.assertTrue(os.path.exists(state_path_for(self.save_path)))
        self.assertEqual(os.path.basename(state_path_for(self.save_path)),
                         "model.gguf" + STATE_SUFFIX)
        self.assertEqual(part_path_for(self.save_path),
                         self.save_path + ".linkfusion.part")

    def test_an_absent_record_is_not_an_error(self):
        self.assertIsNone(DownloadRecord.load_for(self.save_path))

    def test_an_unreadable_record_restarts_the_download(self):
        """A power cut mid-write leaves half a JSON file. Guessing at it would
        mean trusting ranges that may never have been written."""
        with open(state_path_for(self.save_path), "w", encoding="utf-8") as fh:
            fh.write('{"version": 1, "url": "http://host/model.gguf", "rang')
        self.assertIsNone(DownloadRecord.load_for(self.save_path))

    def test_a_record_from_a_newer_build_is_ignored(self):
        self._write_state({"version": STATE_VERSION + 1,
                           "url": "http://host/model.gguf",
                           "save_path": self.save_path,
                           "ranges": [[0, 9999]]})
        self.assertIsNone(DownloadRecord.load_for(self.save_path))

    def test_ranges_that_are_not_pairs_are_not_a_record(self):
        self._write_state({"version": STATE_VERSION,
                           "url": "http://host/model.gguf",
                           "save_path": self.save_path,
                           "ranges": [["a", "b"]]})
        self.assertIsNone(DownloadRecord.load_for(self.save_path))

    def test_throwing_the_record_away_ends_it(self):
        """A discard races a periodic write: the writer must not resurrect a
        record for a file that has just been deleted."""
        record = self._record()
        record.write()
        record.discard()
        self.assertIsNone(DownloadRecord.load_for(self.save_path))
        self.assertFalse(record.write([(0, 99)]))
        self.assertIsNone(DownloadRecord.load_for(self.save_path))

    def test_a_flush_in_flight_at_the_finish_leaves_no_record(self):
        """The recorder can be mid-write when the last segment lands.

        The retired flag alone does not cover this: it is checked before the
        rename, so the recorder's rename lands after the discard and a
        finished download ends with a sidecar beside it.
        """
        record = self._record()
        inside = threading.Event()
        real = session._atomic_write_json

        def slow(path, payload):
            inside.set()
            time.sleep(0.2)
            real(path, payload)

        with mock.patch.object(session, "_atomic_write_json", slow):
            writer = threading.Thread(target=lambda: record.write([(0, 49)]))
            writer.start()
            self.assertTrue(inside.wait(2.0), "the recorder never reached the write")
            record.discard()
            writer.join(5.0)

        self.assertFalse(os.path.exists(state_path_for(self.save_path)),
                         "a finished download left its progress record behind")

    def test_writing_leaves_no_temporary_files(self):
        record = self._record()
        for i in range(5):
            record.write([(0, 100 + i)])
        leftovers = [n for n in os.listdir(self.dir)
                     if n not in (os.path.basename(self.save_path),
                                  os.path.basename(state_path_for(self.save_path)))]
        self.assertEqual(leftovers, [], f"atomic write left {leftovers} behind")


class UsabilityTest(_TempDir):
    """What a saved record has to agree with before a byte is skipped."""

    def _record(self, **kwargs):
        kwargs.setdefault("url", "http://host/model.gguf")
        kwargs.setdefault("save_path", self.save_path)
        kwargs.setdefault("total_size", 1000)
        kwargs.setdefault("ranges", [(0, 499)])
        return DownloadRecord(**kwargs)

    def test_everything_agreeing_is_usable(self):
        record = self._record(etag='"abc"')
        self.assertIsNone(record.why_not_usable_for(
            "http://host/model.gguf", 1000, {"ETag": '"abc"'}, part_size=500))

    def test_header_names_are_matched_case_blindly(self):
        """The HEAD helper hands over dict(resp.headers); a server that spells
        it 'ETag' would otherwise look like a file with no validator at all."""
        record = self._record(etag='"abc"')
        for spelling in ("ETag", "etag", "ETAG"):
            self.assertIsNone(record.why_not_usable_for(
                "http://host/model.gguf", 1000, {spelling: '"abc"'}, 500),
                f"headers spelled {spelling!r} were not recognised")
        refused = record.why_not_usable_for(
            "http://host/model.gguf", 1000, {"ETag": '"zzz"'}, 500)
        self.assertIsNotNone(refused, "a changed ETag was accepted")
        self.assertIn("ETag", refused)

    def test_a_file_replaced_under_the_same_name_is_not_continued(self):
        """Splicing old bytes into a new version of a model gives a file that
        has the right length and is completely wrong."""
        record = self._record()
        refused = record.why_not_usable_for("http://host/model.gguf", 1001, {}, 500)
        self.assertIsNotNone(refused)
        self.assertIn("1001", refused)

    def test_a_different_url_is_not_the_same_download(self):
        record = self._record()
        refused = record.why_not_usable_for("http://other/model.gguf", 1000, {}, 500)
        self.assertIsNotNone(refused)
        self.assertIn("URL", refused)

    def test_last_modified_is_used_when_neither_side_has_an_etag(self):
        stamp = "Tue, 01 Jan 2025 00:00:00 GMT"
        record = self._record(last_modified=stamp)
        self.assertIsNotNone(record.why_not_usable_for(
            "http://host/model.gguf", 1000,
            {"Last-Modified": "Wed, 02 Jan 2025 00:00:00 GMT"}, 500))
        self.assertIsNone(record.why_not_usable_for(
            "http://host/model.gguf", 1000, {"Last-Modified": stamp}, 500))

    def test_a_server_that_gives_no_validator_is_judged_on_size(self):
        self.assertIsNone(self._record().why_not_usable_for(
            "http://host/model.gguf", 1000, {}, 500))

    def test_a_missing_partial_file_refuses_the_progress(self):
        record = self._record()
        refused = record.why_not_usable_for("http://host/model.gguf", 1000, {}, 0)
        self.assertIsNotNone(refused)
        self.assertIn("partial file", refused)

    def test_a_truncated_partial_file_refuses_the_progress(self):
        record = self._record(ranges=[(0, 499)])
        refused = record.why_not_usable_for("http://host/model.gguf", 1000, {}, 300)
        self.assertIsNotNone(refused)
        self.assertIn("500", refused)

    def test_no_progress_is_always_usable(self):
        """Starting over is what a record with nothing in it means."""
        record = self._record(ranges=[])
        self.assertIsNone(record.why_not_usable_for("http://host/model.gguf",
                                                   1000, {}, 0))


class StoreTest(_TempDir):
    def setUp(self):
        super().setUp()
        self.store = Store(folder=self.dir)

    def _item(self, name, status="queued"):
        return {"url": f"http://host/{name}", "save_path": os.path.join(self.dir, name),
                "display_name": name, "status": status, "total_size": 10,
                "downloaded": 3, "error": ""}

    def test_an_absent_queue_is_an_empty_one(self):
        self.assertEqual(self.store.load_queue(), [])

    def test_the_queue_comes_back_as_it_went(self):
        items = [self._item("a.bin"), self._item("b.bin", "paused")]
        self.assertTrue(self.store.save_queue(items))
        self.assertEqual(self.store.load_queue(), items)

    def test_a_corrupt_queue_costs_the_list_and_nothing_else(self):
        """The half-downloaded files and their records are untouched, so the
        list can be rebuilt by re-adding a URL."""
        with open(self.store.queue_path, "w", encoding="utf-8") as fh:
            fh.write("not json at all")
        self.assertEqual(self.store.load_queue(), [])

    def test_entries_that_cannot_be_downloaded_are_left_out(self):
        with open(self.store.queue_path, "w", encoding="utf-8") as fh:
            json.dump({"version": 1, "items": [
                {"url": "http://host/a.bin", "save_path": "a.bin"},
                {"save_path": "no-url.bin"},
                {"url": "http://host/no-path.bin"},
                "not even a dict",
            ]}, fh)
        loaded = self.store.load_queue()
        self.assertEqual([i["url"] for i in loaded], ["http://host/a.bin"])

    def test_the_queue_is_not_rewritten_on_every_progress_tick(self):
        """Progress arrives twice a second per download; the queue file is
        display state, and rewriting it that often is pure disk wear."""
        first = self.store.save_queue([self._item("a.bin")], force=False)
        second = self.store.save_queue([self._item("a.bin"), self._item("b.bin")],
                                       force=False)
        self.assertTrue(first)
        self.assertFalse(second)
        self.assertEqual(len(self.store.load_queue()), 1)
        self.assertTrue(self.store.save_queue([self._item("a.bin"),
                                               self._item("b.bin")], force=True))
        self.assertEqual(len(self.store.load_queue()), 2)

    def test_a_throttle_window_that_has_passed_writes_again(self):
        self.store.save_queue([self._item("a.bin")], force=False)
        self.store._last_queue_write = time.time() - 60
        self.assertTrue(self.store.save_queue([self._item("a.bin"),
                                               self._item("b.bin")], force=False))

    def test_settings_round_trip(self):
        self.assertEqual(self.store.load_settings(), {})
        self.assertTrue(self.store.save_settings({"min_chunk_mb": 96,
                                                 "max_retries": 3}))
        values = self.store.load_settings()
        self.assertEqual(values["min_chunk_mb"], 96)
        self.assertEqual(values["max_retries"], 3)

    def test_unreadable_settings_are_no_settings(self):
        with open(self.store.settings_path, "w", encoding="utf-8") as fh:
            fh.write("\x00\x00")
        self.assertEqual(self.store.load_settings(), {})

    def test_clearing_the_queue_forgets_the_list_only(self):
        items = [self._item("a.bin")]
        self.store.save_queue(items)
        partial = os.path.join(self.dir, "a.bin.linkfusion.part")
        with open(partial, "wb") as fh:
            fh.write(b"bytes")
        self.store.discard()
        self.assertEqual(self.store.load_queue(), [])
        self.assertTrue(os.path.exists(partial),
                        "forgetting the list deleted the download it referred to")
        self.store.discard()      # idempotent


class AppFolderTest(unittest.TestCase):
    def setUp(self):
        # LOCALAPPDATA decides where the real app writes its queue, so it goes
        # back exactly as it was found when this class is done.
        self._saved = os.environ.get("LOCALAPPDATA")

    def tearDown(self):
        if self._saved is None:
            os.environ.pop("LOCALAPPDATA", None)
        else:
            os.environ["LOCALAPPDATA"] = self._saved

    def test_the_app_folder_is_created_and_used(self):
        base = os.path.join(tempfile.mkdtemp(prefix="lf-app-"), "LocalAppData")
        os.environ["LOCALAPPDATA"] = base
        self.addCleanup(shutil.rmtree, os.path.dirname(base), True)
        from linkfusion.session import app_data_dir
        folder = app_data_dir()
        self.assertTrue(os.path.isdir(folder))
        self.assertEqual(os.path.basename(folder), "LinkFusion")

    def test_an_unwritable_app_folder_does_not_stop_the_app_opening(self):
        base = os.path.join(tempfile.mkdtemp(prefix="lf-app-"), "nope")
        with open(base, "w") as fh:              # a file where a folder should be
            fh.write("x")
        os.environ["LOCALAPPDATA"] = base
        self.addCleanup(shutil.rmtree, os.path.dirname(base), True)
        from linkfusion.session import app_data_dir
        self.assertEqual(app_data_dir(), tempfile.gettempdir())


if __name__ == "__main__":
    unittest.main(verbosity=2)
