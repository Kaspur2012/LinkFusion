"""
BondLink client tests against a fake control API.

Run:  python tests\\test_bondlink_client.py
"""

import json
import os
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from linkfusion import bondlink  # noqa: E402
from linkfusion.bondlink import (  # noqa: E402
    ApiError, ApiUnavailable, AuthError, BondLinkClient,
    TokenMissing, TokenUnreadable,
)

STATE = {
    "connected": True, "mode": "speed", "engine": "local",
    "links": [{"name": "Ethernet 2", "status": "up", "rttMs": 0, "rateMbps": 21.9}],
    "bytesUp": 572376, "bytesDown": 163555055,
}


class FakeApi:
    """ThreadingHTTPServer that records requests and can rotate tokens."""

    def __init__(self, token="token-1", state=None, fail_status=None):
        self.token = token
        self.state = state if state is not None else STATE
        self.fail_status = fail_status
        self.raw_body = False
        self.requests = []
        self.reject_first = False  # reject the first request with 401
        self.rotate = False        # on that rejection, rotate the token
        self.token_path = None
        self._token_paths = []
        self._seen = 0

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def _handle(self):
                outer._seen += 1
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else b""
                outer.requests.append((self.command, self.path,
                                       self.headers.get("X-BondLink-Token"), body))
                if outer.fail_status:
                    self.send_response(outer.fail_status)
                    self.end_headers()
                    return
                if outer.reject_first and outer._seen == 1:
                    if outer.rotate and outer.token_path:
                        outer.token = "token-2"
                        with open(outer.token_path, "w", encoding="utf-8") as fh:
                            fh.write("token-2")
                    self.send_response(401)
                    self.end_headers()
                    return
                if self.headers.get("X-BondLink-Token") != outer.token:
                    self.send_response(401)
                    self.end_headers()
                    return
                if outer.raw_body:
                    data = b"not json"
                else:
                    payload = outer.state if self.path == "/api/state" else {"ok": True}
                    data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = _handle
            do_POST = _handle
            do_PATCH = _handle

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        for path in self._token_paths:
            try:
                os.unlink(path)
            except OSError:
                pass
        self._token_paths = []

    def client(self, token="token-1"):
        fd, path = tempfile.mkstemp()
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(token)
        self.token_path = path
        self._token_paths.append(path)
        return BondLinkClient(base_url=self.base_url, token_path=path)


class ClientTest(unittest.TestCase):
    def setUp(self):
        self.api = FakeApi()
        self.addCleanup(self.api.close)
        self.client = self.api.client()

    def test_get_state_sends_token(self):
        self.assertEqual(self.client.get_state(), STATE)
        self.assertEqual(self.api.requests[0][2], "token-1")

    def test_actions_post_to_right_endpoints(self):
        self.assertEqual(self.client.connect(), {"ok": True})
        self.assertEqual(self.client.disconnect(), {"ok": True})
        self.assertEqual(self.client.set_mode("streaming"), {"ok": True})
        paths = [r[1] for r in self.api.requests]
        self.assertEqual(paths, ["/api/connect", "/api/disconnect", "/api/mode"])
        self.assertEqual(json.loads(self.api.requests[2][3]), {"mode": "streaming"})

    def test_token_rotation_retries_once(self):
        # First request is rejected and the token rotates; the client
        # must re-read the token file and retry successfully.
        self.api.reject_first = True
        self.api.rotate = True
        client = self.api.client()
        self.assertEqual(client.get_state(), STATE)
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual(self.api.requests[1][2], "token-2")

    def test_401_after_retry_is_auth_error(self):
        self.api.token = "different"
        with self.assertRaises(AuthError):
            self.client.get_state()
        self.assertEqual(len(self.api.requests), 2)

    def test_missing_token_file(self):
        client = BondLinkClient(base_url=self.api.base_url,
                                token_path=os.path.join(tempfile.gettempdir(),
                                                        "lf-no-such-token-file"))
        with self.assertRaises(TokenMissing):
            client.get_state()

    def test_unreadable_token_file(self):
        client = self.api.client()
        real_open = open

        def guarded(path, *args, **kwargs):
            if path == client.token_path:
                raise PermissionError(13, "Access is denied")
            return real_open(path, *args, **kwargs)

        with patch("builtins.open", guarded):
            with self.assertRaises(TokenUnreadable):
                client.get_state()

    def test_invalid_json_response_is_api_error(self):
        self.api.raw_body = True
        with self.assertRaises(ApiError):
            self.client.get_state()

    def test_start_probe_parses_json_and_keeps_accented_name(self):
        import json, subprocess
        from linkfusion import bondlink
        payload = json.dumps({"links": [
            {"name": "Kết nối", "singleMbps": 30.0, "parallelMbps": 65.0,
             "suggestedWeight": 65}]}, ensure_ascii=False)
        class FakeProc:
            returncode = 0
            def communicate(self, timeout=None):
                return (payload, "")
        with patch.object(bondlink, "find_bondctl", return_value="bondctl.exe"), \
                patch.object(subprocess, "Popen", return_value=FakeProc()) as popen:
            handle = bondlink.start_probe()
            result = handle.wait()
        self.assertEqual(popen.call_args.kwargs["encoding"], "utf-8")
        self.assertEqual(result["links"][0]["name"], "Kết nối")
        self.assertEqual(result["links"][0]["suggestedWeight"], 65)

    def test_start_probe_bad_output(self):
        import subprocess
        from linkfusion import bondlink
        class FakeProc:
            returncode = 1
            def communicate(self, timeout=None):
                return ("", "boom")
            def poll(self):
                return 1
        with patch.object(bondlink, "find_bondctl", return_value="bondctl.exe"), \
                patch.object(subprocess, "Popen", return_value=FakeProc()):
            with self.assertRaises(bondlink.ProbeError):
                bondlink.start_probe().wait()

    def test_api_unavailable(self):
        self.client.get_state()  # prime the cached token
        self.api.close()
        with self.assertRaises(ApiUnavailable):
            self.client.get_state()

    def test_error_status(self):
        self.api.fail_status = 500
        with self.assertRaises(ApiError) as ctx:
            self.client.get_state()
        self.assertEqual(ctx.exception.status, 500)

    def test_proxy_env_is_ignored(self):
        # A dead proxy in the environment must not intercept localhost
        # calls (trust_env=False).
        with patch.dict(os.environ, {"HTTP_PROXY": "http://127.0.0.1:1",
                                     "HTTPS_PROXY": "http://127.0.0.1:1"}):
            self.assertEqual(self.client.get_state(), STATE)


class DiscoveryTest(unittest.TestCase):
    def test_find_bondctl_from_quoted_binpath(self):
        fake = type("Svc", (), {"binpath": lambda self: '"C:\\Program Files\\BondLink\\bondd.exe" -service'})()
        with patch.object(bondlink, "_win_service", lambda name: fake), \
                patch("os.path.isfile", lambda p: p.endswith("bondctl.exe")):
            self.assertEqual(bondlink.find_bondctl(),
                             r"C:\Program Files\BondLink\bondctl.exe")

    def test_service_status_unknown_without_service(self):
        with patch.object(bondlink, "_win_service", lambda name: None), \
                patch.object(bondlink, "find_bondctl", lambda: None):
            self.assertEqual(bondlink.service_status(), "unknown")
            self.assertFalse(bondlink.is_installed())


if __name__ == "__main__":
    unittest.main()
