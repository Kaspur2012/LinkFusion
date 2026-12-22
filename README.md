# LinkFusion — Multi-Connection Internet Accelerator

A Windows application that combines multiple internet connections for faster aggregate throughput.

## Features

- **Parallel Segmented Downloading** — Split a single file download into fixed-size segments (96 MB by default) fetched with HTTP Range requests and combined into one file. This delivers TRUE combined throughput across all usable interfaces.
- **Live Work-Stealing** — Segments sit in a shared queue and each link runs one worker that pulls the next segment, so faster links naturally finish more work; idle workers can steal the tail of a slow in-progress segment.
- **SOCKS5 Proxy Load Balancer** — Local SOCKS5 proxy that distributes client connections across available NICs. Point browsers/apps at `127.0.0.1:1080` for balanced traffic.
- **Live Interface Monitoring** — Real-time latency, packet loss (sliding window), and estimated throughput per interface.
- **Connections You Leave Alone** — Every connection has a ticked box in front of its name in the Download Chunks table. Untick one and it is handed back to the rest of the PC — the film, the call, the game — while the download carries on over the ones still ticked. The Interfaces tab carries the same switch.
- **Per-Link Download Status** — Every connection has a row, whether or not it has fetched anything yet, saying what it is doing now: `active`, `idle`, `stalled` (working, nothing moving), `unstable`, `down`, `done`, or `free` — kept for other apps. Bytes and speed are credited as they arrive, and drop to zero on their own when a link stops.
- **Load-Aware Assignment** — The downloader self-balances through the segment queue; the proxy scores each link by measured throughput, latency, and current flow count.
- **Automatic Failover** — Failed segments are retried and handed off to other links (with a bounded number of hand-offs so a task always terminates); a link that goes down parks its worker and is re-adopted mid-download when it comes back.
- **Resume Across Restarts** — What a download has already fetched is kept, and so is the list of downloads and the settings. Close the program with something half-done, open it the next day, and the file is still in the queue with its percentage; **Start** continues from the bytes on disk instead of fetching them again.
- **Shut Down When the Queue Finishes** — Tick *Shut down the PC when all downloads finish* and walk away. When the queue runs out of work, Windows shuts down after a one-minute grace period, so `shutdown /a` — or unticking the box — still calls it off. A queue stopped by hand never shuts anything down, and the box is unticked on every launch.
- **BondLink Management** — If the BondLink bond daemon is installed, the 🔗 BondLink tab shows its live status and per-link rates, starts/stops it, edits its link priorities and weights, DNS and MTU, and probes each link's speed to suggest weights. BondLink bonds *all* traffic (Steam, browsers, games) while LinkFusion's downloads keep binding physical NICs directly.

## Requirements

- Windows 10/11
- Python 3.10+
- Dependencies (see `requirements.txt`): PyQt6, requests, psutil

## Setup

```bash
cd LinkFusion
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

## Usage

### GUI Mode (default)

```bash
python main.py
```

The GUI starts the health monitor and the load balancer automatically. The SOCKS5 proxy listens only when the operation mode asks for it — Settings → *SOCKS5 Proxy* or *Both* and then *Apply Settings* — on the port set there (default `127.0.0.1:1080`); the status line on the Settings tab always says whether it is listening. It has four tabs:

- **📡 Interfaces** — per-interface table (state, latency, packet loss, throughput) with live throughput graphs, and an *Include* checkbox that takes an interface out of rotation. It is the same switch as the box in front of that connection's name in the Download Chunks table, whichever of the two you change.
- **⬇ Download Accelerator** — URL input, save-path picker, download queue, progress, live speed/ETA, and the *Download Chunks* table: one row per connection, led by the box that keeps it for the downloads or leaves it free, then what it has fetched, its share of the file, its speed, and its status.
- **🔗 BondLink** — the BondLink daemon's status and controls (see [BondLink Integration](#bondlink-integration) below). Hidden state is never guessed: if BondLink isn't installed, the tab says so and points at its install script.
- **⚙ Settings** — operation mode (Download Accelerator / SOCKS5 Proxy / Both), proxy port with a *Restart Proxy* button, retries per segment, segment size (1–256 MB, default 96), ping interval, and throughput probe interval. *Apply Settings* applies the mode and port immediately and remembers the values, so the next session starts with them.

Anything the GUI does unexpectedly is written to `%LOCALAPPDATA%\LinkFusion\linkfusion.log` (rotating, 1 MB × 3) — the windowed build has no console, so that file is where a download's retries and any internal error end up. The same folder holds `queue.json` (the download list) and `settings.json`.

### Download Queue

The Download Accelerator tab is queue-driven:

- Enter a URL and save path and click **Add to queue** to add as many items as you like. Adding a file that is already listed is refused — the row is still there, and two rows for one file would be two downloads writing one partial.
- **Start Queue** processes the items **sequentially, one file at a time, in queue order** (it auto-adds the current inputs if the queue is empty). Items that came back from the last session are started with the rest.
- **Pause/Resume** pauses the *current* download; workers finish the block in flight and wait.
- **Cancel Current** cancels only the current download — the rest of the queue continues — and asks what to do with the bytes so far: **Keep for later** (the default) leaves the partial file and its progress record so the download can be continued; **Delete now** removes both.
- Queued items can be reordered (up/down) or removed individually; removing the one that is running asks the same keep-or-delete question. **Clear Queue** stops the current download, empties the queue and forgets the saved list — the half-downloaded files themselves are left alone.
- **Shut down when done** — the box under the queue buttons does exactly that: leave it ticked for an unattended run and Windows powers off once the queue has no work left. It waits a minute before shutting down, so unticking the box (or `shutdown /a`) still calls it off. **Clear Queue**, closing the window, or a run where nothing finished leaves the PC on, and the box is unticked on every launch.

### Coming Back After a Restart

Closing the program does not lose a download. The list is written to `%LOCALAPPDATA%\LinkFusion\queue.json`, and every part-finished file has a `<name>.linkfusion.state` record beside it listing the byte ranges that are known to be on disk. When the program opens again:

- the list comes back in the order it was left in;
- a download that was part-way is listed as **Paused** with its percentage — nothing restarts by itself, **Start** continues it from the bytes on disk;
- a download that finished stays listed as **Finished** for as long as its file exists;
- **Clear Queue** is what forgets the list.

Saved progress is reused only when the server still answers for the same URL with the same size and the same validator (`ETag`, or `Last-Modified`). If the file was replaced upstream, the download starts over and says why in the status bar — splicing yesterday's bytes into a new version gives a file of the right size and the wrong contents. A `.part` left behind with no `.state` record is not trusted either: which parts of it are intact is unknown, so it is downloaded again.

The same record is written for `--cli download`, so re-running the same command after a Ctrl+C continues from the same place.

### Keeping One Connection Free

A download takes every connection it is allowed to use, which is exactly the wrong thing to do while something else on the PC is trying to stream. The Download Chunks table below the queue lists every connection the program can see — before anything has downloaded, which is usually when you want to say this — each led by a box in front of its name:

- **Untick a connection** to take it out of the downloads. It keeps carrying everything else on the PC, and its row reads `free`: not idle, not broken, just not the downloader's.
- **Tick it again** to hand it back. A download that is already running picks it up again within a second, with nothing to restart.
- Both tabs are one switch: the **Include** checkbox on 📡 Interfaces and the box in front of the name on the Download tab read and write the same state, so they cannot end up disagreeing.
- The change takes effect between segments. The bytes already being fetched on that connection are finished first — up to one segment of bandwidth (96 MB by default) is still spent there — then that worker stops. Nothing is lost or fetched twice: the download carries on over what is ticked.
- The last connection carrying the download cannot be unticked while it is running, because a download with nothing to bind to fails outright; pause or finish it first. With nothing ticked at all, **Start** says so instead of starting a download that cannot work.
- Unticking a connection also takes it out of the SOCKS5 proxy's rotation — one switch meaning "this connection is not the downloader's".
- The choice lasts for the session. Opening the program again has every connection back in the pool.
- `--cli download` uses every connection it finds: the ticks are a GUI choice.

One thing worth checking before blaming the download: the program binds *its own* sockets to the ticked adapters, but a browser's traffic goes wherever the Windows route table sends it. Unticking an interface protects the film only if the film is really coming over that interface.

### Command line

Everything after `--cli` is forwarded to the LinkFusion CLI (which supports the `nics`, `download`, `monitor`, and `proxy` subcommands):

```bash
# List network interfaces
python main.py --cli nics

# Download with parallel connections (-o is optional)
python main.py --cli download "https://example.com/file.zip" -o output.zip

# Monitor interfaces for 60 seconds (-d is optional, default 60)
python main.py --cli monitor -d 60

# Run the SOCKS5 proxy for load balancing (-p is optional, default 1080)
python main.py --cli proxy -p 1080

# Show the CLI's own help (subcommands and options)
python main.py --cli
```

You can also run the built-in live check that fetches the same URL through two NICs and verifies source-IP binding:

```bash
python main.py --test
```

### SOCKS5 Proxy

Configure browsers or applications to use SOCKS5 proxy at `127.0.0.1:1080`. All connections through the proxy are balanced across your available network interfaces based on real-time health metrics.

### BondLink Integration

BondLink is a separate companion daemon (installed from its own `scripts\install.ps1`) that bonds *every* program's traffic (Steam, browsers, games) across your NICs through a local tunnel. LinkFusion manages it from the 🔗 BondLink tab; the two coexist without interfering:

- **Status & on/off.** The tab polls `bondd`'s control API on `127.0.0.1:9331` (token read from `C:\ProgramData\BondLink\control-token`, never logged) and shows connection state, per-link status and rates, and byte totals. **Connect**/**Disconnect** flip the daemon's `enabled` gate; **Start**/**Stop** control the Windows service (UAC retry offered when a non-admin stop/start is denied).
- **Settings editing.** Link rows are editable: untick a link to set it to `never` (its previous priority is remembered for re-ticking; the last enabled link cannot be unticked), change priority (`always` / `secondary` / `backup` / `never`) and weight. DNS and Advanced (MTU) apply through `PATCH /api/config`. Link/DNS/mode changes apply live to new connections; engine, MTU, relay and kill-switch changes are saved and flagged **restart-required** — a banner shows what is pending, and the daemon keeps serving the old values until you restart it.
- **Speed probing.** *Probe links* runs `bondctl probe --json` (about 200 MB per link at 170 Mbps combined, up to ~730 MB on faster links, counted against mobile data) and suggests weights from measured parallel speeds. It asks first, is blocked while a download runs, can be cancelled, and applies through the API — never `bondctl --apply`. The relay engine and kill switch stay disabled in the tab until the relay engine is proven on real Windows.
- **Coexistence.** BondLink's `10.77.0.2` adapter is filtered out of NIC discovery, so downloads never segment through the tunnel; throughput probing defaults to 300 s so it doesn't fight active downloads. On this machine each link has its own default gateway, and source-IP binding was verified to egress directly even with BondLink's `/1` routes installed — see the routing note under Known Limitations.

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                    GUI (PyQt6)                       │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────┐ │
│  │ Interface    │  │ Download     │  │ Settings  │ │
│  │ Monitor      │  │ Accelerator  │  │ Panel     │ │
│  └──────┬───────┘  └──────┬───────┘  └───────────┘ │
└─────────┼─────────────────┼────────────────────────┘
          │                 │
          ▼                 ▼
┌─────────────────────────────────────────────────────┐
│              Core Engine                              │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────┐ │
│  │ Health       │  │ Parallel     │  │ SOCKS5    │ │
│  │ Monitor      │  │ Downloader   │  │ Proxy     │ │
│  │ (psutil +    │  │ (HTTP Range  │  │ (bound    │ │
│  │  ThreadPool) │  │  + requests) │  │  sockets) │ │
│  └──────┬───────┘  └──────┬───────┘  └─────┬─────┘ │
│         │                 │                 │       │
│  ┌──────▼─────────────────▼─────────────────▼─────┐ │
│  │           Load Balancer                         │ │
│  │  (weighted assignment + sticky sessions)       │ │
│  └──────────────────┬─────────────────────────────┘ │
└─────────────────────┼───────────────────────────────┘
                      │
              ┌───────▼────────┐
              │  NIC Binding   │
              │ (source-IP     │
              │  socket bind)  │
              └────────────────┘
```

## Module Reference

| Module | Purpose |
|--------|---------|
| `models.py` | `LinkStatus`, `DownloadChunk`, `DownloadTask` data classes |
| `nic.py` | NIC discovery (psutil), socket binding, HTTP(S) via `requests` with source-IP adapter |
| `health.py` | Background interface health monitoring (TCP ping + throughput probes) |
| `downloader.py` | Parallel segmented downloader: shared segment queue, work-stealing, pause/resume |
| `session.py` | What survives a restart: byte-range progress records beside the partial file, the saved download list and settings, and the range arithmetic behind them |
| `balancer.py` | Flow-level load balancer + SOCKS5 proxy server |
| `cli.py` | Command-line interface (`nics`, `download`, `monitor`, `proxy`) |
| `bondlink.py` | Client for the BondLink daemon's control API (`127.0.0.1:9331`), service control, and `bondctl probe --json` |
| `gui/main_window.py` | PyQt6 graphical interface |
| `gui/bondlink_panel.py` | 🔗 BondLink tab: status, connect/disconnect, service control, settings editing, probing |
| `gui/safe_slot.py` | `safe_slot` decorator and internal-error reporting shared by the GUI |

## Testing

Plain `unittest` — no pytest, no conftest:

```bash
# Progress records and saved state (offline, temp dirs only): range
# arithmetic, atomic writes, and every reason a saved download can be
# refused — replaced file, different URL, missing or truncated partial
python tests\test_session.py

# Work-stealing / segment-splitting unit tests (offline, no network)
python tests\test_work_stealing.py

# Engine resilience suite: segment termination, reconnect/pause/resume,
# stall detection, error classification, health monitor, proxy idle survival
# (offline, no admin rights, no real NICs)
python tests\test_resilience.py

# End-to-end download against a local HTTP server that supports Range
# requests: real HEAD, real bound sockets, .part sidecar and rename,
# a connection dropped mid-segment, a dead port, one shared write handle
# per download (two links must not wedge each other), resuming a stopped
# download (bytes already on disk must not be fetched a second time and the
# finished file must still match, byte for byte), a download paused, closed
# and reopened through the real panel, a connection unticked mid-download
# (it must take no further segment, and must be put back to work when ticked
# again), Add to queue -> Start driven through the real panel, and a finished
# queue reaching the shut-down box (the command is recorded, never run)
# (no internet needed)
python tests\test_download_e2e.py

# GUI, offscreen (no display, no bound ports): stale interface rows,
# queue mutation, operation-mode/port handling, shutdown, the slot guard
# that keeps a widget bug from taking the process down, the download list
# and settings as a later session reads them, the connection ticks that
# lead each row of the Download Chunks table (one setting shared with the
# Interfaces tab, a row for every connection before anything downloads, a
# released one reading free, and the last live connection not released
# mid-download), the shut-down box (only a queue that ended by itself fires
# it, and unticking it calls the shut-down off), and every button clicked
# through its real signal so a mis-wired handler cannot hide. Dialogs are
# answered by the test: an unstubbed modal blocks forever offscreen
$env:QT_QPA_PLATFORM='offscreen'; python tests\test_gui_smoke.py

# Console output: the progress bar and log lines must render (or degrade to
# ASCII) on a legacy code page such as cp1252, never raise mid-download
python tests\test_cli_output.py

# BondLink integration (offline: fake HTTP server, fake service, offscreen):
# NIC discovery excludes the 10.77.0.x tunnel adapter, the control client
# handles token rotation and server error messages, the panel drives
# connect/disconnect, settings patches and probing, and the GUI defaults
# keep the 300 s throughput probe
$env:QT_QPA_PLATFORM='offscreen'; python tests\test_bondlink_discovery.py
$env:QT_QPA_PLATFORM='offscreen'; python tests\test_bondlink_client.py
$env:QT_QPA_PLATFORM='offscreen'; python tests\test_bondlink_panel.py
$env:QT_QPA_PLATFORM='offscreen'; python tests\test_bondlink_gui_defaults.py
```

There are also two in-process GUI smoke scripts for the download queue (`tests\smoke_queue_gui.py`, `tests\smoke_queue_edges.py`); they build the real window with a scripted downloader and require PyQt6 (set `QT_QPA_PLATFORM=offscreen` to run without a visible window).

## How It Works

### Parallel Downloading (True Combined Speed)
1. `HEAD` request gets the file size and checks `Accept-Ranges: bytes` support
2. The file is split into fixed-size segments (default 96 MB) placed in a shared work queue
3. Each usable link gets one worker thread that pulls segments from the queue — faster links naturally complete more segments; idle workers can steal the tail of an in-progress segment
4. Each segment is fetched via a `requests` session bound to a specific NIC's source IP and written at its offset in the `.linkfusion.part` file, which grows as segments land — extending it to the full size up front would mean writing that many zeros before the first byte arrives
5. A failed segment is retried on the same link, then handed off to other links; after a bounded number of hand-offs it fails permanently so the task always reaches a terminal state
6. On success the `.part` file is renamed to the final name; if the server ignores `Range`, the download falls back to a single connection on the best link

### Resuming a Download
1. Each segment that completes adds its byte range to a `<dest>.linkfusion.state` record, written atomically beside the `.part` file (every 5 s, on pause, and on close)
2. Closing the program keeps the partial bytes and writes the download list to `%LOCALAPPDATA%\LinkFusion\queue.json`
3. On the next start the record is checked against a fresh `HEAD`: same URL, same size, same `ETag`/`Last-Modified`, and a `.part` at least as long as the highest recorded byte
4. A segment is skipped when one recorded range covers it in full — never on "the totals add up", because a seam between two ranges is a hole. Progress is tracked as ranges, not segment numbers, so changing the segment size does not invalidate a part-finished download
5. Bytes already on disk are credited to progress at once and left out of the reported speed, so a resumed download shows the rate it is really fetching at

### Keeping a Connection Out of a Download
1. The box in front of a connection's name in the Download Chunks table sets `user_disabled` on its link, which is what `is_usable` reports and therefore what both the downloader and the proxy choose links from
2. The rows come from the health monitor rather than from the download, so every connection has a row and a box before it has fetched anything — which is when the choice is normally made
3. A worker re-reads its own link at the top of every loop, so a released connection finishes the segment in flight and then stops rather than pulling another
4. A release is logged as *released for other apps, stopping* rather than as a link failure, and no reconnect patience is spent waiting for it to come back
5. Ticking it again needs nothing: the mid-download adoption check hands a worker to any usable link that does not have a live one, within half a second
6. The last connection actually carrying traffic cannot be released while a download runs — one live link is the difference between a slower download and a failed one

### SOCKS5 Proxy Balancing
1. Proxy listens on `127.0.0.1:1080`
2. Client connects, SOCKS5 handshake performed
3. Load balancer picks the best NIC based on current load + health (sticky per 5-tuple, so a flow keeps its NIC)
4. Upstream connection opened via socket bound to that NIC's IP
5. Data bridged between client and upstream

## Known Limitations

- **Windows-only.** NIC discovery (psutil with a PowerShell `Get-NetAdapter` fallback) and source-IP socket binding are written for Windows.
- **Segmented downloading is plain HTTP/HTTPS Range requests.** A server that ignores `Range` (no `Accept-Ranges: bytes`, or a non-`206` answer to a ranged request) degrades the download to a single connection.
- **The SOCKS5 proxy supports `CONNECT` over IPv4 only** (IPv4 and hostname targets; IPv6 is rejected with a reply, and `BIND`/`UDP ASSOCIATE` are not supported).
- **Resume survives closing the app, a crash, and a reboot — not a power cut in a five-second window.** Progress ranges are flushed every 5 s, on pause, and on close, and both saved files are written atomically, so an interrupted write cannot corrupt them. What is not covered is the gap between a range being recorded and the operating system having written those bytes to the disk: only a hard power loss (or a pulled disk) shortly after a flush can leave a range claimed but not really there. Closing the app, a crash and a normal shutdown all leave the OS cache intact, which is what a resumed download reads.
- **A partial file is only resumable where it was left.** The progress record is a `<name>.linkfusion.state` file next to the `<name>.linkfusion.part` it describes; renaming or moving one without the other means the download starts over.
- **Multiple NICs need per-link routing.** Binding a socket to an adapter's source IP does not change the routing decision; each link needs its own default gateway/policy-route setup, otherwise sockets bound to that adapter cannot reach the internet and their segments simply fail over to the links that can. Verified exception: on this Windows 10 machine, where each link has its own default gateway, source-IP binding egressed on the bound interface even with BondLink's `/1` routes installed (both NICs carried a segmented download directly, with no tunnel flows for the server) — do not assume that holds on a machine with a single default gateway.
- **Which connection other programs use is still Windows' decision.** The connection ticks decide what the downloader and the proxy bind to, nothing else. If the video is not actually coming over the interface that was unticked — the route table decides that, not this program — freeing it will not stop the buffering.
- **Releasing a connection frees it between segments.** Whatever is in flight on it is fetched to the end first, so up to one segment (96 MB by default) can still be spent there after the untick. Ticking it back needs no restart; the ticks themselves are not remembered between sessions.
- **Proxy connections on a dead link are not migrated.** When a link drops, new connections are assigned elsewhere, but an already-established TCP socket stays where it was — the application must reconnect.
- **The shut-down is Windows' own, one minute late.** The box asks Windows to power off after a minute of grace, which is what leaves room to call it off; a program holding unsaved work can still block the shutdown, and the PC stays on. The box is per session and is never remembered.
- **`dist\` is generated output, not source.** Rebuild after code changes with `pyinstaller linkfusion.spec`, which produces `dist\LinkFusion\LinkFusion.exe`. An exe built from an older tree keeps behaving like the older code, so check the timestamp before testing a fix.
- **The BondLink tab manages the local engine only in practice.** The relay engine, relay address/pin editing, and the kill switch are disabled in the tab until bonding over a real relay and the kill switch are proven on Windows (the relay must run on a different machine — running it here loops through the tunnel's own routes). The daemon also needs IPv6 binding disabled on its primary interface or IPv6-capable apps bypass the IPv4-only tunnel.

## License

MIT — see the [LICENSE](LICENSE) file.
