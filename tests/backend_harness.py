"""Run either Windows backend against a fresh, disposable data directory."""

from contextlib import contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlencode


ROOT = Path(__file__).resolve().parents[1]


def fresh_port():
    for _ in range(64):
        port = 20000 + secrets.randbelow(26000)
        with socket.socket() as listener:
            try:
                listener.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port
    raise RuntimeError("Could not reserve a loopback benchmark port")


@dataclass
class Backend:
    distribution: Path

    def __post_init__(self):
        self.distribution = self.distribution.resolve(strict=True)

    def populate(self, directory):
        """Copy binaries and bundled libraries only, even for an existing distribution."""
        directory.mkdir(parents=True, exist_ok=True)
        for name in ("PersonalWiki.exe", "PersonalWikiDBFix.exe"):
            shutil.copy2(self.distribution / name, directory)
        internal = self.distribution / "_internal"
        if internal.is_dir():
            shutil.copytree(internal, directory / "_internal")

    def executable_bytes(self):
        return {
            "server": (self.distribution / "PersonalWiki.exe").stat().st_size,
            "db_fix": (self.distribution / "PersonalWikiDBFix.exe").stat().st_size,
            "runtime": sum(path.stat().st_size for path in
                           (self.distribution / "_internal").rglob("*") if path.is_file()),
        }


@dataclass
class Live:
    port: int
    process: subprocess.Popen
    startup_ms: float

    def call(self, path, method="GET", *, body=None, form=None, raw=None, headers=None, expected=200):
        headers = dict(headers or {})
        headers.setdefault("Connection", "close")
        if body is not None:
            body = json.dumps(body, ensure_ascii=False).encode()
            headers.setdefault("Content-Type", "application/json")
        if form is not None:
            body = urlencode(form)
            headers.setdefault("Content-Type", "application/x-www-form-urlencoded")
        if raw is not None:
            body = raw
        with connection(self.port) as conn:
            conn.request(method, path, body=body, headers=headers)
            response = conn.getresponse()
            raw = response.read()
            if expected is not None and response.status != expected:
                raise AssertionError(f"{method} {path}: {response.status} != {expected}, {raw[:512]!r}")
            content_type = response.headers.get_content_type()
            if content_type == "application/json":
                result = json.loads(raw)
            elif content_type.startswith("text/"):
                result = raw.decode("utf-8")
            else:
                result = raw
            return response.status, response.headers, result


@contextmanager
def connection(port):
    # Use a distinct loopback source on Windows. Some loopback filters reset
    # same-address connections, even with a bare HTTP server.
    source = ("127.0.0.2", 0) if os.name == "nt" else None
    conn = HTTPConnection("127.0.0.1", port, timeout=60, source_address=source)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def launch(directory, *, port=None, timeout=600):
    directory = Path(directory).resolve(strict=True)
    port = fresh_port() if port is None else port
    config = directory / "wikisettings.cfg"
    old_config = config.read_text(encoding="utf-8-sig") if config.exists() else ""
    old_config = "\n".join(line for line in old_config.splitlines()
                           if line.partition("=")[0].strip().casefold() != "port")
    config.write_text(f"port={port}\n{old_config}", encoding="utf-8")
    with tempfile.TemporaryFile() as log:
        started = time.perf_counter()
        with subprocess.Popen(
            [directory / "PersonalWiki.exe"], cwd=directory, stdout=log, stderr=log,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            env={**os.environ, "PYTHONUTF8": "1", "PERSONALWIKI_NO_BROWSER": "1"},
        ) as process:
            try:
                while True:
                    if process.poll() is not None or time.perf_counter() - started > timeout:
                        log.seek(0)
                        raise RuntimeError(f"Backend failed to start ({process.poll()})\n"
                                           + log.read().decode("utf-8", "replace"))
                    try:
                        with connection(port) as conn:
                            conn.request("GET", "/api/client/bootstrap")
                            response = conn.getresponse()
                            response.read()
                            if response.status == 200:
                                break
                    except OSError:
                        time.sleep(0.005)
                yield Live(port, process, (time.perf_counter() - started) * 1000)
            except BaseException as error:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=30)
                log.seek(0, os.SEEK_END)
                log.seek(max(0, log.tell() - 8192))
                error.add_note(f"Server log (exit {process.poll()}):\n" + log.read().decode("utf-8", "replace"))
                raise
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=30)
