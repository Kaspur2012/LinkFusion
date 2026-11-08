"""Data models for LinkFusion."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional
import time


class LinkState(Enum):
    UP = "up"
    DOWN = "down"
    DEGRADED = "degraded"


@dataclass
class LinkStatus:
    """Status of a single network interface."""
    name: str
    description: str = ""
    interface_index: int = 0
    mac_address: str = ""
    ip_address: str = ""
    state: LinkState = LinkState.DOWN
    avg_latency: float = float('inf')  # milliseconds
    packet_loss: float = 0.0  # percentage 0-100
    est_throughput: float = 0.0  # bytes per second
    last_updated: float = field(default_factory=time.time)
    
    # Health monitoring stats
    ping_count: int = 0
    ping_success: int = 0
    ping_failures: int = 0
    
    # User override — if True, link is excluded from downloads/proxy
    user_disabled: bool = False
    
    @property
    def is_usable(self) -> bool:
        """Whether this link can be used for bonding."""
        if self.user_disabled:
            return False
        return self.state == LinkState.UP and self.packet_loss < 50
    
    @property
    def weight(self) -> float:
        """Relative weight for load balancing (higher = more capacity).
        
        For bulk file transfers, sustained throughput matters far more than
        latency. Latency only affects TCP ramp-up time, not steady-state speed.
        """
        if not self.is_usable:
            return 0
        # Throughput is the primary factor; latency only a small tie-breaker
        latency_penalty = 1.0 if self.avg_latency < 50 else 0.85
        return max(self.est_throughput, 1) * latency_penalty
    
    def __str__(self) -> str:
        state_str = self.state.value
        latency_str = f"{self.avg_latency:.1f}ms" if self.avg_latency != float('inf') else "N/A"
        throughput_str = self._format_throughput(self.est_throughput)
        return (f"[{state_str.upper()}] {self.name} ({self.ip_address}) "
                f"Latency: {latency_str} | Loss: {self.packet_loss:.1f}% | "
                f"Throughput: {throughput_str}")
    
    @staticmethod
    def _format_throughput(bps: float) -> str:
        """Format bytes per second to human-readable string."""
        if bps == 0:
            return "N/A"
        for unit in ['B/s', 'KB/s', 'MB/s', 'GB/s']:
            if bps < 1024:
                return f"{bps:.1f} {unit}"
            bps /= 1024
        return f"{bps:.1f} TB/s"


@dataclass
class DownloadChunk:
    """Represents a chunk of a file being downloaded."""
    start_byte: int
    end_byte: int
    link_name: str = ""
    downloaded_bytes: int = 0
    status: str = "pending"  # pending, downloading, complete, failed, retrying
    retry_count: int = 0
    max_retries: int = 3
    steal_requested_at: Optional[int] = None   # byte offset at which the owner should stop
    steal_claimed: bool = False                # prevents two idle workers claiming the same victim
    requeue_count: int = 0                     # times handed back to the pool after a failure
    
    @property
    def size(self) -> int:
        return self.end_byte - self.start_byte + 1
    
    @property
    def progress(self) -> float:
        """Progress as a fraction 0-1."""
        if self.size == 0:
            return 0
        return self.downloaded_bytes / self.size
    
    @property
    def is_complete(self) -> bool:
        return self.status == "complete"
    
    @property
    def is_failed(self) -> bool:
        return self.status == "failed"


@dataclass
class DownloadTask:
    """Represents an entire download operation."""
    url: str
    save_path: str
    total_size: int = 0
    chunks: list = field(default_factory=list)
    status: str = "pending"  # pending, downloading, complete, failed, paused
    total_downloaded: int = 0
    start_time: float = 0
    end_time: float = 0
    combined_throughput: float = 0
    
    @property
    def progress(self) -> float:
        if self.total_size == 0:
            return 0
        return self.total_downloaded / self.total_size

    @property
    def write_path(self) -> str:
        """Path bytes are actually written to while downloading.

        run() points this at a '.part' sibling so the real destination is only
        ever a complete file. Falls back to save_path when no sidecar is in use.
        """
        return getattr(self, '_part_path', None) or self.save_path
    
    @property
    def elapsed_time(self) -> float:
        if self.start_time == 0:
            return 0
        if self.end_time > 0:
            return self.end_time - self.start_time
        return time.time() - self.start_time
    
    @property
    def eta(self) -> float:
        """Estimated time remaining in seconds."""
        if self.progress >= 1 or self.combined_throughput == 0:
            return 0
        remaining = self.total_size - self.total_downloaded
        return remaining / self.combined_throughput
