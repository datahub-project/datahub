"""Load the built remote from its own trusted HTTPS origin in Chromium."""

import base64
import functools
import hashlib
import http.server
import json
import os
from pathlib import Path
import ssl
import subprocess
import tempfile
import threading

root = Path(__file__).resolve().parent / "build"


class Host(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/fixture-config.json":
            return super().do_GET()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(self.server.fixture_config).encode())


class Remote(http.server.SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header("Access-Control-Allow-Origin", self.server.host_origin)
        super().end_headers()


with (
    tempfile.TemporaryDirectory() as temporary,
    http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), functools.partial(Host, directory=root / "host")
    ) as host,
    http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), functools.partial(Remote, directory=root)
    ) as remote,
):
    # Pin the temporary test certificate in Chromium, scoped to this invocation.
    key, cert = (Path(temporary) / name for name in ("key.pem", "cert.pem"))
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-keyout",
            key,
            "-out",
            cert,
        ],
        check=True,
        stderr=subprocess.DEVNULL,
    )
    public_key = subprocess.check_output(
        ["openssl", "pkey", "-in", key, "-pubout", "-outform", "DER"]
    )
    pin = base64.b64encode(hashlib.sha256(public_key).digest()).decode()
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    remote.socket = tls.wrap_socket(remote.socket, server_side=True)
    remote_origin = f"https://127.0.0.1:{remote.server_port}"
    remote.host_origin = f"http://127.0.0.1:{host.server_port}"
    host.fixture_config = {
        "trustedEsmOrigins": [remote_origin],
        "remoteEntry": remote_origin + "/remote/assets/remoteEntry.js",
    }
    for server in (host, remote):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    chrome = [
        os.environ.get("CHROME_BIN", "google-chrome"),
        "--headless",
        "--no-sandbox",
        "--disable-dev-shm-usage",
        "--dump-dom",
        "--virtual-time-budget=15000",
        f"--ignore-certificate-errors-spki-list={pin}",
        remote.host_origin + "/",
    ]
    page = subprocess.check_output(chrome, timeout=60, text=True)
    if 'data-fixture="passed"' not in page:
        raise SystemExit(page)
    host.fixture_config["trustedEsmOrigins"] = []
    page = subprocess.check_output(chrome, timeout=60, text=True)
    if "Untrusted ESM entry URL" not in page or 'data-fixture="passed"' in page:
        raise SystemExit(page)
