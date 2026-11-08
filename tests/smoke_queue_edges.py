"""Edge cases: failed item (queue continues), cancel current, clear queue."""
import sys, time, threading, os, shutil, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
import logging
logging.basicConfig(level=logging.WARNING)
from PyQt6.QtWidgets import QApplication
from linkfusion.gui.main_window import QueueItem

app = QApplication(sys.argv)
from linkfusion import session
from linkfusion.gui.main_window import MainWindow
# The panel now remembers the list between runs, so this script needs somewhere
# to remember it that is not the folder holding the real downloads.
_store_dir = tempfile.mkdtemp(prefix="lf-smoke-")
w = MainWindow(store=session.Store(folder=_store_dir))
p = w.download_panel

class FakeTask:
    def __init__(self, url):
        self.url = url
        self.save_path = "X:/t.bin"
        self.status = "downloading"
        self.total_size = 100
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
    def __init__(self, behavior):
        self.behavior = behavior  # url -> 'ok' | 'fail' | 'hang'
        self.finished = []
    def on_progress(self, cb): self._cb = cb
    def on_complete(self, cb): pass
    def on_error(self, cb): self._err = cb
    def on_chunk_complete(self, cb): pass
    def on_cancelled(self, cb): pass
    def create_task(self, url, save_path):
        return FakeTask(url)
    def run(self, task):
        def go():
            b = self.behavior.get(task.url, "ok")
            if b == "fail":
                time.sleep(0.1)
                task.status = "failed"
                if self._err: self._err(task, "boom: connection reset")
                self.finished.append(task.url)
            elif b == "hang":
                # stay downloading until cancelled
                while task.status == "downloading":
                    time.sleep(0.05)
            else:
                for _ in range(10):
                    task.total_downloaded += 10
                    if self._cb: self._cb(task)
                    time.sleep(0.05)
                task.status = "complete"
                self.finished.append(task.url)
        threading.Thread(target=go, daemon=True).start()
        return task
    def pause(self, t): t.status = "paused"
    def resume(self, t): t.status = "downloading"
    def cancel(self, t, delete_file=True):
        if t.status in ("downloading", "paused"):
            t.status = "cancelled"

fd = FakeDownloader({
    "https://a/x.bin": "fail",
    "https://b/y.bin": "ok",
    "https://c/z.bin": "hang",
})
p.downloader = fd
p.downloader.on_progress(lambda t: p._progress_updated.emit(t))
p.downloader.on_error(lambda t, e: p._download_error.emit(t, e))

def pump(seconds):
    t0 = time.time()
    while time.time() - t0 < seconds:
        app.processEvents()
        time.sleep(0.01)

# --- Test A: failed item is skipped, queue continues ---
for url, path in [("https://a/x.bin", "X:/x.bin"),
                  ("https://b/y.bin", "X:/y.bin")]:
    p._queue_items.append(QueueItem(url, path))
p._rebuild_queue_table()
p._start_queue()
pump(6)
states = {i.url: i.status for i in p._queue_items}
print("A states:", states, flush=True)
assert states["https://a/x.bin"] == "Failed", states
assert states["https://b/y.bin"] == "Finished", states
assert fd.finished == ["https://a/x.bin", "https://b/y.bin"], fd.finished
print("A: failed item skipped, queue continued  OK", flush=True)

# --- Test B: cancel the (hanging) current item; queue ends, no modal ---
p._queue_items.clear()
p._current_item = None
for url, path in [("https://c/z.bin", "X:/z.bin")]:
    p._queue_items.append(QueueItem(url, path))
p._rebuild_queue_table()
p._start_queue()
pump(1)  # let it start downloading
assert p._queue_running, "queue should be running"
assert p._current_item.status == QueueItem.DOWNLOADING, p._current_item.status
# simulate user clicking Cancel -> Yes (bypass the modal by calling downloader directly)
p.downloader.cancel(p.current_task, delete_file=True)
pump(3)
st = p._queue_items[0].status
print("B after cancel:", st, "queue_running:", p._queue_running, flush=True)
assert st == QueueItem.CANCELLED, st
assert not p._queue_running
print("B: cancel current -> item Cancelled, queue ended  OK", flush=True)

# --- Test C: clear queue mid-download ---
p._queue_items.clear()
p._current_item = None
for url, path in [("https://c/z.bin", "X:/z.bin"),
                  ("https://b/y.bin", "X:/y.bin")]:
    p._queue_items.append(QueueItem(url, path))
p._rebuild_queue_table()
p._start_queue()
pump(1)
assert p._queue_running
p._clear_queue()
pump(2)
print("C after clear:", len(p._queue_items), "queue_running:", p._queue_running,
      "start enabled:", p.start_btn.isEnabled(), flush=True)
assert p._queue_items == []
assert not p._queue_running
assert p.start_btn.isEnabled()
print("C: clear queue = full reset  OK", flush=True)

print("ALL EDGE-CASE TESTS PASSED", flush=True)
shutil.rmtree(_store_dir, ignore_errors=True)
