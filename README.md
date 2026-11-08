# LinkFusion — Multi-Connection Internet Accelerator

A Windows application that combines multiple internet connections for faster aggregate throughput.

## Features

- **Parallel Segmented Downloading** — Split a single file download into fixed-size segments (16 MB by default) fetched with HTTP Range requests and combined into one file. This delivers TRUE combined throughput across all usable interfaces.
- **Live Work-Stealing** — Segments sit in a shared queue and each link runs one worker that pulls the next segment, so faster links naturally finish more work; idle workers can steal the tail of a slow in-progress segment.
- **SOCKS5 Proxy Load Balancer** — Local SOCKS5 proxy that distributes client connections across available NICs. Point browsers/apps at `127.0.0.1:1080` for balanced traffic.
- **Live Interface Monitoring** — Real-time latency, packet loss (sliding window), and estimated throughput per interface.
- **Per-Link Download Status** — The per-link table reports what each connection is doing now: `active`, `idle`, `stalled` (working, nothing moving), `unstable`, `down`, `done`. Bytes and speed are credited as they arrive, and drop to zero on their own when a link stops.
- **Load-Aware Assignment** — The downloader self-balances through the segment queue; the proxy scores each link by measured throughput, latency, and current flow count.
- **Automatic Failover** — Failed segments are retried and handed off to other links (with a bounded number of hand-offs so a task always terminates); a link that goes down parks its worker and is re-adopted mid-download when it comes back.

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

The GUI starts the health monitor and the load balancer automatically. The SOCKS5 proxy listens only when the operation mode asks for it — Settings → *SOCKS5 Proxy* or *Both* and then *Apply Settings* — on the port set there (default `127.0.0.1:1080`); the status line on the Settings tab always says whether it is listening. It has three tabs:

- **📡 Interfaces** — per-interface table (state, latency, packet loss, throughput) with live throughput graphs, and an *Include* checkbox that takes an interface out of rotation.
- **⬇ Download Accelerator** — URL input, save-path picker, download queue, progress, live speed/ETA, and a per-segment status table.
- **⚙ Settings** — operation mode (Download Accelerator / SOCKS5 Proxy / Both), proxy port with a *Restart Proxy* button, retries per segment, segment size (1–256 MB, default 16), ping interval, and throughput probe interval. *Apply Settings* applies the mode and port immediately; no restart needed.

Anything the GUI does unexpectedly is written to `%LOCALAPPDATA%\LinkFusion\linkfusion.log` (rotating, 1 MB × 3) — the windowed build has no console, so that file is where a download's retries and any internal error end up.

### Download Queue

The Download Accelerator tab is queue-driven:

- Enter a URL and save path and click **Add to queue** to add as many items as you like.
- **Start Queue** processes the items **sequentially, one file at a time, in queue order** (it auto-adds the current inputs if the queue is empty).
- **Pause/Resume** pauses the *current* download; workers finish the block in flight and wait.
- **Cancel Current** cancels only the current download — the rest of the queue continues.
- Queued items can be reordered (up/down) or removed individually; **Clear Queue** stops the current download and empties the queue.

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
| `balancer.py` | Flow-level load balancer + SOCKS5 proxy server |
| `cli.py` | Command-line interface (`nics`, `download`, `monitor`, `proxy`) |
| `gui/main_window.py` | PyQt6 graphical interface |

## Testing

Plain `unittest` — no pytest, no conftest:

```bash
# Work-stealing / segment-splitting unit tests (offline, no network)
python tests\test_work_stealing.py

# Engine resilience suite: segment termination, reconnect/pause/resume,
# stall detection, error classification, health monitor, proxy idle survival
# (offline, no admin rights, no real NICs)
python tests\test_resilience.py

# End-to-end download against a local HTTP server that supports Range
# requests: real HEAD, real bound sockets, .part sidecar and rename,
# a connection dropped mid-segment, a dead port, one shared write handle
# per download (two links must not wedge each other), and Add to queue ->
# Start driven through the real panel (no internet needed)
python tests\test_download_e2e.py

# GUI, offscreen (no display, no bound ports): stale interface rows,
# queue mutation, operation-mode/port handling, shutdown, the slot guard
# that keeps a widget bug from taking the process down, and every button
# clicked through its real signal so a mis-wired handler cannot hide
$env:QT_QPA_PLATFORM='offscreen'; python tests\test_gui_smoke.py

# Console output: the progress bar and log lines must render (or degrade to
# ASCII) on a legacy code page such as cp1252, never raise mid-download
python tests\test_cli_output.py
```

There are also two in-process GUI smoke scripts for the download queue (`tests\smoke_queue_gui.py`, `tests\smoke_queue_edges.py`); they build the real window with a scripted downloader and require PyQt6 (set `QT_QPA_PLATFORM=offscreen` to run without a visible window).

## How It Works

### Parallel Downloading (True Combined Speed)
1. `HEAD` request gets the file size and checks `Accept-Ranges: bytes` support
2. The file is split into fixed-size segments (default 16 MB) placed in a shared work queue
3. Each usable link gets one worker thread that pulls segments from the queue — faster links naturally complete more segments; idle workers can steal the tail of an in-progress segment
4. Each segment is fetched via a `requests` session bound to a specific NIC's source IP and written at its offset in the `.linkfusion.part` file, which grows as segments land — extending it to the full size up front would mean writing that many zeros before the first byte arrives
5. A failed segment is retried on the same link, then handed off to other links; after a bounded number of hand-offs it fails permanently so the task always reaches a terminal state
6. On success the `.part` file is renamed to the final name; if the server ignores `Range`, the download falls back to a single connection on the best link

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
- **No resuming across app restarts.** Pause/resume works only while the app is running. Closing the app mid-download leaves a `<name>.linkfusion.part` partial file next to the destination; it is renamed to the final name on completion and deleted when a download is cancelled. The `.part` file is not picked up again.
- **Multiple NICs need per-link routing.** Binding a socket to an adapter's source IP does not change the routing decision; each link needs its own default gateway/policy-route setup, otherwise sockets bound to that adapter cannot reach the internet and their segments simply fail over to the links that can.
- **Proxy connections on a dead link are not migrated.** When a link drops, new connections are assigned elsewhere, but an already-established TCP socket stays where it was — the application must reconnect.
- **`dist\` is generated output, not source.** Rebuild after code changes with `pyinstaller linkfusion.spec`, which produces `dist\LinkFusion\LinkFusion.exe`. An exe built from an older tree keeps behaving like the older code, so check the timestamp before testing a fix.

## License

MIT — see the [LICENSE](LICENSE) file.
