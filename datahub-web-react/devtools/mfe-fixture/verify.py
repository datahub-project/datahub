"""Serve both production builds on one origin and check the browser result."""
import functools
import http.server
import os
from pathlib import Path
import subprocess
import threading

root = Path(__file__).resolve().parent / "build"
handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=root)
with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    page = subprocess.check_output([
        os.environ.get("CHROME_BIN", "google-chrome"), "--headless", "--no-sandbox",
        "--disable-dev-shm-usage", "--dump-dom", "--virtual-time-budget=15000",
        f"http://127.0.0.1:{server.server_port}/",
    ], timeout=60, text=True)
    if 'data-fixture="passed"' not in page:
        raise SystemExit(page)
