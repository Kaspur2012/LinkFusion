"""Client for the BondLink daemon's local control API.

Talks to bondd over HTTP on 127.0.0.1:9331 with the per-start token
stored next to the config. No Qt here — the GUI panel owns threads
and signals; this module is pure requests + subprocess.

Token handling: read from the control-token file, kept only in
memory, and re-read once after a 401 (the token rotates whenever
the service restarts). The token is never logged or persisted.
"""

import json
import logging
import os
import subprocess

import requests

logger = logging.getLogger(__name__)

DEFAULT_BASE_URL = "http://127.0.0.1:9331"
DEFAULT_TOKEN_PATH = os.path.join(
    os.environ.get("ProgramData", r"C:\ProgramData"),
    "BondLink", "control-token")
DEFAULT_LOG_PATH = os.path.join(
    os.environ.get("ProgramData", r"C:\ProgramData"),
    "BondLink", "bondd.log")
SERVICE_NAME = "BondLink"
SPEEDIFY_SERVICE = "Speedify"
CONNECT_TIMEOUT = 1.0
READ_TIMEOUT = 5.0
_CREATE_NO_WINDOW = 0x08000000


class BondLinkError(Exception):
    """Base class for BondLink client failures."""


class ApiUnavailable(BondLinkError):
    """The control API did not answer (service down or still starting)."""


class TokenMissing(BondLinkError):
    """The control-token file does not exist yet (briefly, on first start)."""


class TokenUnreadable(BondLinkError):
    """The control-token file exists but cannot be read (wrong user)."""


class AuthError(BondLinkError):
    """The API rejected the token even after re-reading it."""


class ApiError(BondLinkError):
    """The API answered with an error status."""

    def __init__(self, message, status=None, field=None):
        super().__init__(message)
        self.status = status
        self.field = field


class BondLinkClient:
    """HTTP client for the BondLink control API."""

    def __init__(self, base_url=DEFAULT_BASE_URL, token_path=DEFAULT_TOKEN_PATH,
                 session=None):
        self.base_url = base_url.rstrip("/")
        self.token_path = token_path
        self._token = None
        self._session = session or requests.Session()
        # A system proxy must never intercept localhost control calls.
        self._session.trust_env = False

    # -- token -----------------------------------------------------------

    def _read_token(self):
        try:
            with open(self.token_path, "r", encoding="utf-8") as fh:
                token = fh.read().strip()
        except FileNotFoundError as exc:
            raise TokenMissing(f"{self.token_path} does not exist") from exc
        except OSError as exc:
            raise TokenUnreadable(f"cannot read {self.token_path}: {exc}") from exc
        if not token:
            raise TokenUnreadable(f"{self.token_path} is empty")
        return token

    # -- transport ---------------------------------------------------------

    def _request(self, method, path, read_timeout=None, **kwargs):
        if self._token is None:
            self._token = self._read_token()
        for attempt in (0, 1):
            headers = dict(kwargs.pop("headers", {}) or {})
            headers["X-BondLink-Token"] = self._token
            try:
                resp = self._session.request(
                    method, f"{self.base_url}{path}",
                    headers=headers,
                    timeout=(CONNECT_TIMEOUT, READ_TIMEOUT if read_timeout is None
                             else read_timeout),
                    **kwargs)
            except requests.RequestException as exc:
                raise ApiUnavailable(f"control API unreachable: {exc}") from exc
            if resp.status_code == 401 and attempt == 0:
                # Token rotated (service restarted): re-read and retry once.
                self._token = self._read_token()
                continue
            if resp.status_code == 401:
                raise AuthError("control API rejected the token after refresh")
            if resp.status_code >= 400:
                # Surface the server's validation message, if any.
                message, field = f"{method} {path}: HTTP {resp.status_code}", None
                try:
                    body = resp.json()
                    if isinstance(body, dict) and body.get("error"):
                        message = f"{body['error']}"
                        field = body.get("field")
                except ValueError:
                    pass
                raise ApiError(message, status=resp.status_code, field=field)
            if not resp.content:
                return {}
            try:
                return resp.json()
            except ValueError as exc:
                raise ApiError(f"{method} {path}: response is not JSON",
                               status=resp.status_code) from exc
        raise AuthError("control API rejected the token")

    # -- API ---------------------------------------------------------------

    def get_state(self):
        """GET /api/state -> dict with connected, mode, engine, links, bytes."""
        return self._request("GET", "/api/state")

    def connect(self):
        return self._request("POST", "/api/connect")

    def disconnect(self):
        return self._request("POST", "/api/disconnect")

    def set_mode(self, mode):
        return self._request("POST", "/api/mode", json={"mode": mode})

    def get_config(self):
        """GET /api/config (Phase 2 endpoint; raises ApiError 404 on old bondd)."""
        return self._request("GET", "/api/config")

    def patch_config(self, payload):
        """PATCH /api/config with a partial config update.

        Longer read timeout: a DNS change runs several netsh and
        PowerShell calls server-side, and a slow one must not be
        reported as unreachable after it already saved.
        """
        return self._request("PATCH", "/api/config", json=payload,
                             read_timeout=30.0)


# -- service helpers (psutil + sc.exe) --------------------------------------


def _win_service(name):
    try:
        import psutil
        return psutil.win_service_get(name)
    except Exception:
        return None


def service_status(name=SERVICE_NAME):
    """'running', 'stopped', or 'unknown' (not installed / psutil error)."""
    svc = _win_service(name)
    if svc is None:
        return "unknown"
    try:
        return svc.status()
    except Exception:
        return "unknown"


def is_installed():
    """True when the BondLink service itself exists.

    A stray bondctl.exe without the service must not show a Start
    button that cannot work.
    """
    return _win_service(SERVICE_NAME) is not None


def find_bondctl():
    """Locate bondctl.exe: next to the service binary, then Program Files."""
    svc = _win_service(SERVICE_NAME)
    if svc is not None:
        try:
            binpath = svc.binpath()
            exe = binpath.split('"')[1] if '"' in binpath else binpath.split()[0]
            candidate = os.path.join(os.path.dirname(exe), "bondctl.exe")
            if os.path.isfile(candidate):
                return candidate
        except Exception:
            pass
    candidate = os.path.join(os.environ.get("ProgramFiles", r"C:\Program Files"),
                             "BondLink", "bondctl.exe")
    return candidate if os.path.isfile(candidate) else None


def speedify_running():
    return service_status(SPEEDIFY_SERVICE) == "running"


def _sc(*args):
    """Run sc.exe. Returns (ok, message, returncode); 5 = access denied."""
    try:
        proc = subprocess.run(["sc.exe", *args], capture_output=True, text=True,
                              timeout=30, creationflags=_CREATE_NO_WINDOW)
        return proc.returncode == 0, (proc.stdout + proc.stderr).strip(), proc.returncode
    except Exception as exc:  # noqa: BLE001 - surface any sc.exe failure to the UI
        return False, str(exc), -1


class ProbeError(BondLinkError):
    """bondctl probe failed or produced no usable output."""


class ProbeHandle:
    """A running ``bondctl probe --json`` process.

    Read-only: suggestions are applied by the caller through the
    control API, never with bondctl --apply. The handle keeps the
    Popen so the probe can be cancelled (LinkFusion closing,
    Cancel, or a download starting) instead of downloading on
    after the window is gone.
    """

    def __init__(self, proc):
        self._proc = proc
        self._cancelled = False

    @property
    def running(self):
        return self._proc.poll() is None

    def wait(self, timeout_s=120.0):
        try:
            out, err = self._proc.communicate(timeout=timeout_s)
        except subprocess.TimeoutExpired as exc:
            self.terminate()
            raise ProbeError(f"probe timed out after {timeout_s:.0f} s") from exc
        if self._cancelled:
            raise ProbeError("probe cancelled")
        if self._proc.returncode != 0:
            raise ProbeError(err.strip() or f"bondctl probe exited {self._proc.returncode}")
        try:
            result = json.loads(out)
        except ValueError as exc:
            raise ProbeError("probe output was not JSON") from exc
        if not isinstance(result, dict) or not isinstance(result.get("links"), list) \
                or not result["links"]:
            raise ProbeError("probe output had no links")
        return result

    def terminate(self):
        if self._proc.poll() is None:
            self._cancelled = True
            try:
                self._proc.terminate()
                self._proc.wait(timeout=5)
            except Exception:  # noqa: BLE001 - best effort on cancel
                try:
                    self._proc.kill()
                except Exception:  # noqa: BLE001
                    pass


def start_probe():
    """Start ``bondctl probe --json`` and return a ProbeHandle."""
    exe = find_bondctl()
    if not exe:
        raise ProbeError("bondctl not found; is BondLink installed?")
    try:
        proc = subprocess.Popen(
            [exe, "probe", "--json"], stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, encoding="utf-8",
            creationflags=_CREATE_NO_WINDOW)
    except OSError as exc:
        raise ProbeError(f"cannot run {exe}: {exc}") from exc
    return ProbeHandle(proc)


def start_service(name=SERVICE_NAME):
    """Start the service. Returns (ok, message, returncode)."""
    ok, out, code = _sc("start", name)
    return ok, (out if not ok else f"{name} started"), code


def stop_service(name=SERVICE_NAME):
    """Stop the service. Returns (ok, message, returncode)."""
    ok, out, code = _sc("stop", name)
    return ok, (out if not ok else f"{name} stopped"), code
