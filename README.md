# LinkFusion — Multi-Connection Internet Accelerator

A Windows application that combines multiple internet connections for faster aggregate throughput.

## Features

- **Parallel Segmented Downloading** — Split single file downloads across multiple connections using HTTP Range requests. This delivers TRUE combined throughput (no server needed).
- **SOCKS5 Proxy Load Balancer** — Local SOCKS5 proxy that distributes client connections across available NICs. Point browsers/apps at `127.0.0.1:1080` for balanced traffic.
- **Live Interface Monitoring** — Real-time latency, packet loss, and throughput per interface.
- **Smart Weighting** — Faster links get bigger download chunks and more proxy connections.
- **Automatic Failover** — Chunks and connections reassigned when a link drops.

## Requirements

- Windows 10/11
- Python 3.10+

## Setup

```bash
cd D:\pi_project\LinkFusion
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

## Usage

### GUI Mode (default)
```bash
python main.py
```

### CLI Mode
```bash
# List network interfaces
python main.py --cli nics

# Download with parallel connections
python main.py --cli download "https://example.com/file.zip" -o output.zip

# Run SOCKS5 proxy for load balancing
python main.py --cli proxy -p 1080

# Monitor interfaces in real-time
python main.py --cli monitor -d 60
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
| `downloader.py` | Parallel segmented downloader with HTTP Range support |
| `balancer.py` | Flow-level load balancer + SOCKS5 proxy server |
| `cli.py` | Command-line interface |
| `gui/main_window.py` | PyQt6 graphical interface |

## Testing

```bash
python tests/test_linkfusion.py -v
```

## How It Works

### Parallel Downloading (True Combined Speed)
1. `HEAD` request gets file size and checks `Accept-Ranges: bytes` support
2. File is split into chunks weighted by each link's measured throughput
3. Each chunk downloads via a socket bound to a specific NIC's IP
4. Chunks written at correct offsets in a pre-allocated output file
5. Failed chunks automatically retried on other links

### SOCKS5 Proxy Balancing
1. Proxy listens on `127.0.0.1:1080`
2. Client connects, SOCKS5 handshake performed
3. Load balancer picks best NIC based on current load + health
4. Upstream connection opened via socket bound to that NIC's IP
5. Data bridged between client and upstream

## License

MIT
