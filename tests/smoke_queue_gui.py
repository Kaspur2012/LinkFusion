import sys, time, logging, threading, os, shutil, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
logging.basicConfig(level=logging.WARNING)
from PyQt6.QtWidgets import QApplication
from linkfusion import session
from linkfusion.gui.main_window import DownloadPanel, QueueItem, MainWindow

app = QApplication(sys.argv)

# --- 1. UI construction (full MainWindow) ---
# A scratch folder for the saved queue: the panel remembers the list between
# runs now, and this script has no business editing the real one.
_store_dir = tempfile.mkdtemp(prefix="lf-smoke-")
w = MainWindow(store=session.Store(folder=_store_dir))
p = w.download_panel
print('MainWindow built OK', flush=True)

# --- 2. Add / reorder / delete items ---
p.url_input.setText('https://ex.com/a.zip')
p.output_path.setText('C:/dl/a.zip')
p._add_to_queue()
p.url_input.setText('https://ex.com/b.zip')
p.output_path.setText('C:/dl/b.zip')
p._add_to_queue()
p.url_input.setText('https://ex.com/c.zip')
p.output_path.setText('C:/dl/c.zip')
p._add_to_queue()
assert len(p._queue_items) == 3, 'expected 3 items'
assert p.queue_table.rowCount() == 3
print('added 3 items; table rows:', p.queue_table.rowCount(), flush=True)

b = p._queue_items[1]
p._on_move_item(b, -1)
assert [i.display_name for i in p._queue_items] == ['b.zip', 'a.zip', 'c.zip'], p._queue_items
print('reorder OK:', [i.display_name for i in p._queue_items], flush=True)

p._clear_inputs()
assert p.url_input.text() == '' and p.output_path.text() == ''
print('clear inputs OK', flush=True)

a = p._queue_items[1]
p._on_delete_item(a)
assert [i.display_name for i in p._queue_items] == ['b.zip', 'c.zip']
print('delete OK:', [i.display_name for i in p._queue_items], flush=True)

b.status = QueueItem.DOWNLOADING
p._on_move_item(b, -1)
assert [i.display_name for i in p._queue_items] == ['b.zip', 'c.zip'], 'download item must not move'
print('move guard OK', flush=True)

# --- 3. Queue worker with a fake downloader ---
class FakeTask:
    def __init__(self, url, save_path):
        self.url = url
        self.save_path = save_path
        self.status = 'downloading'
        self.total_size = 10 * 1024 * 1024
        self.total_downloaded = 0
        self.chunks = []
        self._link_stats = {}
        self.eta = 0
        self.combined_throughput = 0
        self.elapsed_time = 0

    @property
    def progress(self):
        return self.total_downloaded / self.total_size

class FakeDownloader:
    def __init__(self):
        self.results = []
        self._progress_cb = None
        self._complete_cb = None
        self._error_cb = None

    def on_progress(self, cb): self._progress_cb = cb
    def on_complete(self, cb): self._complete_cb = cb
    def on_error(self, cb): self._error_cb = cb
    def on_chunk_complete(self, cb): pass
    def on_cancelled(self, cb): pass

    def create_task(self, url, save_path):
        return FakeTask(url, save_path)

    def run(self, task):
        def go():
            for _ in range(5):
                task.total_downloaded += task.total_size // 10
                if self._progress_cb:
                    self._progress_cb(task)
                time.sleep(0.05)
            task.status = 'complete'
            self.results.append(task.url)
            if self._complete_cb:
                self._complete_cb(task)
        threading.Thread(target=go, daemon=True).start()
        return task

    def pause(self, t): t.status = 'paused'
    def resume(self, t): t.status = 'downloading'
    def cancel(self, t, delete_file=True): t.status = 'cancelled'

fd = FakeDownloader()
p.downloader = fd
p.downloader.on_progress(lambda t: p._progress_updated.emit(t))
p.downloader.on_complete(lambda t: p._download_complete.emit(t))
p.downloader.on_error(lambda t, e: p._download_error.emit(t, e))

b.status = QueueItem.QUEUED
p._rebuild_queue_table()
p._start_queue()
assert p._queue_running
print('queue started', flush=True)

t0 = time.time()
while p._queue_running and time.time() - t0 < 15:
    app.processEvents()
    time.sleep(0.01)
print('queue finished:', not p._queue_running, flush=True)
print('order downloaded:', fd.results, flush=True)
print('item states:', [(i.display_name, i.status) for i in p._queue_items], flush=True)
assert fd.results == ['https://ex.com/b.zip', 'https://ex.com/c.zip'], 'wrong order'
assert all(i.status == QueueItem.FINISHED for i in p._queue_items)
print('ALL QUEUE TESTS PASSED', flush=True)
shutil.rmtree(_store_dir, ignore_errors=True)

# NOTE: appended helpers must be defined before FakeTask is used above —
# patch FakeTask fields used by _on_progress/_update_chunk_table
class _Patch:
    pass
