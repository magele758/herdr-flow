"""Loopback-only, read-only GraphSnapshot viewer with a separate Herdr focus action."""

from __future__ import annotations

import base64
from contextlib import closing
from dataclasses import dataclass
import hashlib
import html
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import secrets
import signal
import socket
import sqlite3
import subprocess
import threading
import time
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit
import webbrowser

from . import config_ui, graph, memory, v1_driver
from .contracts import GRAPH_SCHEMA_VERSION, GraphNode, GraphSnapshot, default_ledger_path


_UNAVAILABLE = "当前节点无可用本机 Herdr 终端"
_LOCAL_HOSTS = ("127.0.0.1", "localhost")
_LIVE_STATES = frozenset(("live", "running", "idle", "working", "done", "ready", "blocked", "error", "active"))
_KEEPALIVE = 15.0
_LIVE_POLL = 2.0
_BATCH_POLL = 0.75
_MEDIA_CHUNK = 64 * 1024
_MEDIA_TYPES = {
    ".mp4": "video/mp4", ".webm": "video/webm", ".png": "image/png",
    ".json": "application/json; charset=utf-8", ".md": "text/markdown; charset=utf-8",
}
_MEDIA_FETCH_SITES = frozenset(("same-origin", "none"))
_RANGE = re.compile(r"bytes=([0-9]{0,18})-([0-9]{0,18})")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_ENTRY_INDEX = re.compile(r"[0-9]{1,4}")

Record = dict[str, Any]
FocusCallback = Callable[[str, str | None], Any]


def _json(value: Any) -> str:
    return (
        json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        .replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
    )


def _offline_data(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _offline_data(item) for key, item in value.items()
                if key not in ("api_token", "focus_enabled", "media_token")}
    if isinstance(value, (tuple, list)):
        return [_offline_data(item) for item in value]
    return value


@dataclass(frozen=True)
class _Scope:
    run_id: str | None = None
    batch_id: str | None = None

    def __post_init__(self):
        if self.run_id and self.batch_id:
            raise ValueError("Specify only one of run_id or batch_id")


class VizWebServer(ThreadingHTTPServer):
    """Serve a repository's ledger and legacy batches without creating either."""

    daemon_threads = True

    def __init__(
        self, port: int = 0, *, db_path: Path | None = None, run_id: str | None = None,
        batch_id: str | None = None, repo_path: str | None = None, poll_interval: float = .3,
        focus_callback: FocusCallback | None = None, focus_enabled: bool = True,
        config_enabled: bool = False, media_enabled: bool = False,
    ):
        self.default_scope = _Scope(run_id, batch_id)
        if not math.isfinite(poll_interval) or poll_interval <= 0:
            raise ValueError("poll_interval must be finite and positive")
        self.db_path = Path(db_path or default_ledger_path()).expanduser().resolve()
        self.db_uri = self.db_path.as_uri() + "?mode=ro"
        self.repo_path = str(Path(repo_path or self._run_repo(run_id) or ".").expanduser().resolve())
        self.poll_interval = poll_interval
        self.focus_callback = focus_callback
        self.focus_enabled = focus_enabled
        self.config_enabled = config_enabled
        self.media_enabled = media_enabled
        self.token = secrets.token_urlsafe(32)
        self.media_token = secrets.token_urlsafe(32)
        self._digest_lock = threading.Lock()
        self._digests: dict[tuple[str, int, int], str] = {}
        self.stop_event = threading.Event()
        self._stream_lock = threading.Lock()
        self._streams: set[socket.socket] = set()
        self._last_request = time.monotonic()
        super().__init__(("127.0.0.1", port), _Handler)

    @property
    def origin(self) -> str:
        return f"http://127.0.0.1:{self.server_port}"

    def _run_repo(self, run_id: str | None) -> str | None:
        if run_id and self.db_path.is_file():
            with closing(sqlite3.connect(self.db_uri, uri=True, timeout=2)) as db:
                row = db.execute("SELECT repo_path FROM runs WHERE run_id = ?", (run_id,)).fetchone()
                if row:
                    return str(Path(row[0]).expanduser().resolve())
        return None

    def verified_digest(self, path: Path, fd: int, info: os.stat_result) -> str:
        """SHA-256 of an open artifact, cached by file identity so media seeks stay cheap."""
        key = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        with self._digest_lock:
            cached = self._digests.get(key)
        if cached:
            return cached
        digest, offset = hashlib.sha256(), 0
        while chunk := os.pread(fd, _MEDIA_CHUNK, offset):
            digest.update(chunk)
            offset += len(chunk)
        with self._digest_lock:
            if len(self._digests) >= 256:
                self._digests.clear()
            self._digests[key] = digest.hexdigest()
        return digest.hexdigest()

    def track_request(self) -> None:
        with self._stream_lock:
            self._last_request = time.monotonic()

    def track_stream(self, connection: socket.socket, opened: bool) -> None:
        with self._stream_lock:
            self._last_request = time.monotonic()
            if opened:
                self._streams.add(connection)
            else:
                self._streams.discard(connection)

    def idle_for(self, duration: float) -> bool:
        with self._stream_lock:
            return not self._streams and time.monotonic() - self._last_request >= duration

    def shutdown(self) -> None:
        self.stop_event.set()
        super().shutdown()

    def server_close(self) -> None:
        self.stop_event.set()
        with self._stream_lock:
            for connection in self._streams:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        super().server_close()

    def snapshot(
        self, *, run_id: str | None = None, batch_id: str | None = None, repo: bool = False,
        live: bool = False, if_revision: str | None = None, events: bool = False,
    ) -> Record:
        scope = self.resolve_scope(run_id, batch_id, repo=repo)
        return self._snapshot(scope, live=live, if_revision=if_revision, events=events)

    def resolve_scope(self, run_id: str | None, batch_id: str | None, *, repo: bool = False) -> _Scope:
        if repo and (run_id or batch_id):
            raise ValueError("Specify only one scope")
        return _Scope(run_id, batch_id) if repo or run_id or batch_id else self.default_scope

    def _snapshot(
        self, scope: _Scope, *, live: bool = False, if_revision: str | None = None, events: bool = False,
    ) -> Record:
        if scope.run_id:
            if self._run_repo(scope.run_id) != self.repo_path:
                raise ValueError("Unknown run in this repository")
            snapshot = graph.build_run_graph(self.db_path, scope.run_id, live=live, if_revision=if_revision)
        elif scope.batch_id:
            snapshot = graph.build_batch_graph(self.repo_path, scope.batch_id, live=live, if_revision=if_revision)
        else:
            snapshot = graph.build_repo_graph(self.db_path, self.repo_path, live=live, if_revision=if_revision)
        if events and snapshot.get("event_cursors"):
            self._attach_events(snapshot)
        return snapshot

    def _attach_events(self, snapshot: Record) -> None:
        with closing(sqlite3.connect(self.db_uri, uri=True, timeout=2)) as db:
            for node in snapshot.get("nodes", ()):
                if node["kind"] != "run" or "recent_events" in node["data"]:
                    continue
                run_id = node["data"]["run_id"]
                cursor = snapshot["event_cursors"][run_id]
                rows = db.execute(
                    "SELECT envelope FROM events WHERE run_id=? AND seq<=? ORDER BY seq DESC LIMIT 40",
                    (run_id, cursor),
                ).fetchall()
                node["data"]["recent_events"] = graph._recent_events(
                    [json.loads(row[0]) for row in reversed(rows)],
                )

    def batch_stamp(self, scope: _Scope) -> tuple:
        """Watch legacy state and ready-file changes, which live outside SQLite."""
        root = v1_driver.state_root_for_repo(self.repo_path)
        paths = [root / scope.batch_id / "state.json"] if scope.batch_id else sorted(root.glob("*/state.json"))
        stamp = []
        for path in paths:
            try:
                stamp.append((path, path.stat().st_mtime_ns, path.parent.stat().st_mtime_ns))
            except FileNotFoundError:
                continue
        return tuple(stamp)


def create_viz_server(
    *, db_path: Path | None = None, run_id: str | None = None, batch_id: str | None = None,
    repo_path: str | None = None, host: str = "127.0.0.1", port: int = 0,
    poll_interval: float = .3, focus_callback: FocusCallback | None = None, focus_enabled: bool = True,
    config_enabled: bool = False, media_enabled: bool = False,
) -> VizWebServer:
    """Bind a loopback HTTP server. Call serve_forever to start receiving requests."""
    if host != "127.0.0.1":
        raise ValueError("Viewer must bind to 127.0.0.1")
    return VizWebServer(
        port, db_path=db_path, run_id=run_id, batch_id=batch_id, repo_path=repo_path,
        poll_interval=poll_interval, focus_callback=focus_callback, focus_enabled=focus_enabled,
        config_enabled=config_enabled, media_enabled=media_enabled,
    )


def _safe_component(value: str | None) -> bool:
    return bool(value) and value not in (".", "..") and not any(char in value for char in "/\\\0")


def _parse_range(header: str | None, size: int) -> tuple[int, int] | None:
    """Parse one RFC 9110 byte range. None means serve the full body; ValueError means 416."""
    match = _RANGE.fullmatch(header.strip()) if header else None
    if not match:
        return None
    first, last = match.groups()
    if not first and not last:
        return None
    if not first:
        length = int(last)
        if length == 0 or size == 0:
            raise ValueError("unsatisfiable range")
        return max(0, size - length), size - 1
    start = int(first)
    end = min(int(last), size - 1) if last else size - 1
    if start >= size or start > end:
        raise ValueError("unsatisfiable range")
    return start, end


def _local_terminal(node: Record, terminal: Record) -> tuple[str, str | None] | None:
    data = node["data"]
    registered = data.get("terminal_id")
    address = terminal.get("address")
    pane = terminal.get("pane_id")
    if (not isinstance(registered, str) or not registered or "/" in registered
            or not isinstance(address, str) or not address or "/" in address
            or data.get("host") not in (None, "", "local", "localhost", "127.0.0.1")
            or data.get("adapter") in ("headless", "ssh_tmux")
            or terminal.get("status") not in _LIVE_STATES):
        return None
    return address, pane if isinstance(pane, str) and pane else None


def _invoke_focus(method: str, args: Record) -> tuple[str, subprocess.CompletedProcess[str]]:
    binary = v1_driver.herdr_app_bin()
    deadline = time.monotonic() + 3
    result = subprocess.run(
        [binary, "do", method, _json(args)], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=3, check=False,
    )
    remaining = deadline - time.monotonic()
    if result.returncode and method == "agent.focus" and remaining > 0:
        method = "terminal.peek"
        result = subprocess.run(
            [binary, "do", method, _json(args)], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=remaining, check=False,
        )
    return method, result


class _Handler(BaseHTTPRequestHandler):
    server: VizWebServer
    timeout = 5

    def log_message(self, *_):
        pass

    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        super().end_headers()

    def _send(
        self, body: Record | str, status: int = 200, content_type: str = "application/json", csp: str = "",
    ) -> None:
        payload = (_json(body) if isinstance(body, dict) else body).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        if content_type == "text/html":
            self.send_header("Content-Security-Policy", csp or _HTML_CSP)
        self.end_headers()
        self.wfile.write(payload)

    def _authority(self) -> str | None:
        hosts = self.headers.get_all("Host") or []
        port = self.server.server_port
        allowed = {f"{host}:{port}" for host in _LOCAL_HOSTS} | set(_LOCAL_HOSTS)
        host = hosts[0].lower() if len(hosts) == 1 else ""
        if host not in allowed:
            return None
        return host if ":" in host or port == 80 else f"{host}:{port}"

    def _route(self) -> tuple[str, Record]:
        url = urlsplit(self.path)
        if url.scheme or url.netloc:
            raise ValueError("Expected a local request path")
        params = parse_qs(url.query, max_num_fields=20)
        return url.path, {key: values[0] for key, values in params.items()}

    def do_GET(self) -> None:
        if not self._authority():
            self._send({"ok": False, "detail": "Loopback Host required"}, 403)
            return
        self.server.track_request()
        try:
            path, query = self._route()
            if path == "/api/health":
                self._send({"ok": True, "schema_version": GRAPH_SCHEMA_VERSION})
            elif path == "/api/index":
                self._send(graph.list_viz_index(self.server.db_path, repo_path=self.server.repo_path))
            elif path in ("/", "/api/snapshot", "/api/events"):
                scope = self.server.resolve_scope(
                    query.get("run_id"), query.get("batch_id"), repo=query.get("scope") == "repo",
                )
                if path == "/api/events":
                    self._events(scope)
                elif path == "/api/snapshot":
                    enabled = query.get("live", "").lower() in ("1", "true", "yes")
                    self._send(self.server._snapshot(scope, live=enabled, if_revision=query.get("if_revision")))
                else:
                    enabled = self.server.focus_enabled
                    snapshot = self.server._snapshot(scope, live=enabled, events=True)
                    self._send(render_standalone_html(
                        snapshot, live_sse=True, focus_enabled=enabled, api_token=self.server.token,
                        config_enabled=self.server.config_enabled,
                        media_token=self.server.media_token if self.server.media_enabled else "",
                    ), content_type="text/html")
            elif path == "/api/artifact" and self.server.media_enabled:
                self._artifact()
            elif self.server.config_enabled and path in ("/config", "/api/config"):
                self._config_get(path)
            else:
                self._send({"error": "Not found"}, 404)
        except (ValueError, FileNotFoundError) as exc:
            self._send({"error": str(exc)}, 404)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            pass
        except (OSError, sqlite3.Error):
            self._send({"error": "Snapshot unavailable"}, 503)

    def _artifact(self) -> None:
        """Serve one ledger-registered UI artifact; clients name (run, manifest, entry), never a path."""
        server = self.server
        authority = self._authority()
        sites = self.headers.get_all("Sec-Fetch-Site") or []
        origins = self.headers.get_all("Origin")
        if (len(sites) > 1 or (sites and sites[0].strip().lower() not in _MEDIA_FETCH_SITES)
                or origins not in (None, [f"http://{authority}"])):
            self._send({"error": "Forbidden"}, 403)
            return
        params = parse_qs(urlsplit(self.path).query, max_num_fields=20)
        single = {key: values[0] for key, values in params.items() if len(values) == 1}
        token = single.get("t", "")
        if not token.isascii() or not secrets.compare_digest(token.encode(), server.media_token.encode()):
            self._send({"error": "Forbidden"}, 403)
            return
        run_id, manifest_id, entry_text = single.get("run_id"), single.get("manifest"), single.get("entry", "")
        if not (_safe_component(run_id) and _safe_component(manifest_id) and _ENTRY_INDEX.fullmatch(entry_text)):
            self._send({"error": "Not found"}, 404)
            return
        found = self._artifact_file(run_id, manifest_id, int(entry_text))
        if found is None:
            self._send({"error": "Not found"}, 404)
            return
        if isinstance(found, str):
            self._send({"error": found}, 409)
            return
        fd, info, entry, suffix = found
        try:
            self._stream_artifact(fd, info.st_size, entry["sha256"], _MEDIA_TYPES[suffix])
        finally:
            os.close(fd)

    def _artifact_file(self, run_id: str, manifest_id: str, index: int):
        """Resolve and verify an artifact: None for not found, a message for integrity failure."""
        server = self.server
        if not server.db_path.is_file():
            return None
        try:
            with closing(sqlite3.connect(server.db_uri, uri=True, timeout=2)) as db:
                row = db.execute(
                    "SELECT m.data, r.repo_path FROM manifests m JOIN runs r ON r.run_id = m.run_id"
                    " WHERE m.manifest_id = ? AND m.run_id = ?", (manifest_id, run_id),
                ).fetchone()
        except sqlite3.OperationalError:
            return None
        if row is None or str(Path(row[1]).expanduser().resolve()) != server.repo_path:
            return None
        try:
            entries = json.loads(row[0])["entries"]
            entry = entries[index]
            name = PurePosixPath(str(entry["uri"]).replace("\\", "/")).name
            kind, digest, size = entry["kind"], entry["sha256"], entry["size_bytes"]
        except (ValueError, KeyError, IndexError, TypeError):
            return None
        suffix = PurePosixPath(name).suffix.lower()
        if (not str(kind).startswith("ui_") or suffix not in _MEDIA_TYPES or not _safe_component(name)
                or not isinstance(digest, str) or not _SHA256.fullmatch(digest.lower())
                or isinstance(size, bool) or not isinstance(size, int)):
            return None
        entry = {**entry, "sha256": digest.lower()}
        root = server.db_path.parent
        try:
            fd, info = memory.open_regular_nofollow(root, ("runs", run_id, "artifacts", manifest_id, name))
        except memory.MemoryValidationError:
            return None
        try:
            if info.st_size != size:
                os.close(fd)
                return "artifact size mismatch"
            path = root / "runs" / run_id / "artifacts" / manifest_id / name
            if server.verified_digest(path, fd, info) != entry["sha256"]:
                os.close(fd)
                return "artifact digest mismatch"
        except BaseException:
            os.close(fd)
            raise
        return fd, info, entry, suffix

    def _stream_artifact(self, fd: int, size: int, sha256: str, content_type: str) -> None:
        server = self.server
        etag = f'"sha256-{sha256}"'
        selected: tuple[int, int] | None = None
        ranges = self.headers.get_all("Range") or []
        if len(ranges) == 1 and self.headers.get("If-Range", etag).strip() == etag:
            try:
                selected = _parse_range(ranges[0], size)
            except ValueError:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{size}")
                self.send_header("Content-Length", "0")
                self.send_header("ETag", etag)
                self.end_headers()
                return
        start, end = selected or (0, size - 1)
        length = end - start + 1 if size else 0
        self.send_response(206 if selected else 200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        if selected:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.send_header("ETag", etag)
        self.send_header("Content-Disposition", "inline")
        self.send_header("Cross-Origin-Resource-Policy", "same-origin")
        self.send_header("Content-Security-Policy", "sandbox")
        self.end_headers()
        self.connection.settimeout(60)
        server.track_stream(self.connection, True)
        try:
            offset, remaining = start, length
            while remaining > 0:
                chunk = os.pread(fd, min(_MEDIA_CHUNK, remaining), offset)
                if not chunk:
                    break
                self.wfile.write(chunk)
                offset += len(chunk)
                remaining -= len(chunk)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            # Browsers abandon the old connection whenever the user seeks.
            self.close_connection = True
        finally:
            server.track_stream(self.connection, False)

    def _events(self, scope: _Scope) -> None:
        server = self.server
        observer = None
        try:
            if server.db_path.is_file():
                observer = sqlite3.connect(server.db_uri, uri=True, isolation_level=None, timeout=2)
            version = observer.execute("PRAGMA data_version").fetchone()[0] if observer else None
            batch_stamp = None if scope.run_id else server.batch_stamp(scope)
            snapshot = server._snapshot(scope, live=server.focus_enabled, events=True)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            server.track_stream(self.connection, True)
            try:
                self._push_snapshot(snapshot)
                last_sent = time.monotonic()
                next_live, next_batch = last_sent + _LIVE_POLL, last_sent + _BATCH_POLL
                while not server.stop_event.wait(min(server.poll_interval, _KEEPALIVE)):
                    now = time.monotonic()
                    if observer is None and server.db_path.is_file():
                        observer = sqlite3.connect(server.db_uri, uri=True, isolation_level=None, timeout=2)
                    current = observer.execute("PRAGMA data_version").fetchone()[0] if observer else None
                    changed = version != current
                    version = current
                    if batch_stamp is not None and now >= next_batch:
                        stamp = server.batch_stamp(scope)
                        changed |= stamp != batch_stamp
                        batch_stamp, next_batch = stamp, now + _BATCH_POLL
                    previous = self._stream_key(snapshot)
                    if changed:
                        live = snapshot.get("live")
                        snapshot = server._snapshot(scope, events=True)
                        if live is not None:
                            snapshot["live"] = live
                    if server.focus_enabled and (changed or now >= next_live):
                        snapshot["live"] = graph._live_state(GraphNode.from_dict(node) for node in snapshot["nodes"])
                        next_live = now + _LIVE_POLL
                    if previous != self._stream_key(snapshot):
                        self._push_snapshot(snapshot)
                        last_sent = now
                    elif now - last_sent >= _KEEPALIVE:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        last_sent = now
            except (OSError, ValueError, sqlite3.Error):
                # The browser reconnects after a broken socket or a transient projection error.
                pass
            finally:
                server.track_stream(self.connection, False)
        finally:
            if observer is not None:
                observer.close()

    @staticmethod
    def _stream_key(snapshot: Record) -> tuple:
        live = snapshot.get("live") or {}
        return snapshot["revision"], live.get("status"), live.get("terminals")

    def _push_snapshot(self, snapshot: Record) -> None:
        self.wfile.write(f"event: snapshot\ndata: {_json(snapshot)}\n\n".encode())
        self.wfile.flush()

    def _config_get(self, path: str) -> None:
        try:
            state = config_ui.get_config_state()
        except ValueError as exc:
            self._send({"ok": False, "error": str(exc)}, 400)
            return
        if path == "/api/config":
            self._send({"ok": True, "state": state})
        else:
            page = config_ui.render_config_html(initial_state=state, api_token=self.server.token, embedded=True)
            self._send(page, content_type="text/html", csp=_CONFIG_CSP)

    def _config_post(self, authority: str) -> None:
        origins = self.headers.get_all("Origin")
        tokens = self.headers.get_all("X-Hflow-Token") or []
        if (origins not in (None, [f"http://{authority}"])
                or len(tokens) != 1 or not secrets.compare_digest(tokens[0].encode(), self.server.token.encode())):
            self._send({"ok": False, "error": "Origin or token rejected"}, 403)
            return
        if len(self.headers.get_all("Content-Type") or []) != 1 or self.headers.get_content_type() != "application/json":
            self._send({"ok": False, "error": "Expected application/json"}, 415)
            return
        body: object = None

        def _public_config_error(exc: BaseException) -> str:
            raw_url = None
            extra_values: list[str] = []
            payload = body.get("payload") if isinstance(body, dict) else None
            if isinstance(payload, dict):
                candidate = payload.get("url")
                if isinstance(candidate, str):
                    raw_url = candidate
                extra_values = [value for value in payload.values() if isinstance(value, str)]
            return config_ui._redact_config_error(str(exc), raw_url, extra_values=extra_values)

        try:
            lengths = self.headers.get_all("Content-Length") or []
            if (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal()
                    or self.headers.get("Transfer-Encoding") or not 0 < int(lengths[0]) <= 65536):
                raise ValueError("Invalid Content-Length")
            body = json.loads(self.rfile.read(int(lengths[0])))
            if not isinstance(body, dict) or body.keys() != {"action", "payload"}:
                raise ValueError("Expected an action and payload")
            reply = config_ui.apply_config_mutation(body["action"], body["payload"])
        except (ValueError, RecursionError) as exc:
            self._send({"ok": False, "error": _public_config_error(exc)}, 400)
            return
        except OSError as exc:
            self._send({"ok": False, "error": _public_config_error(exc)}, 500)
            return
        self._send(reply)

    def _focus_reply(self, status: int, detail: str, method: str | None = None) -> None:
        self._send({"ok": status == 200, "method": method, "detail": detail}, status)

    def do_POST(self) -> None:
        try:
            self._post()
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            pass

    def _post(self) -> None:
        authority = self._authority()
        if not authority:
            self._focus_reply(403, "Loopback Host required")
            return
        server = self.server
        server.track_request()
        if self.path == "/api/config" and server.config_enabled:
            self._config_post(authority)
            return
        if self.path != "/api/focus" or not server.focus_enabled:
            self._focus_reply(404, "Not found")
            return
        origins = self.headers.get_all("Origin")
        tokens = self.headers.get_all("X-Hflow-Token") or []
        if (origins not in (None, [f"http://{authority}"])
                or len(tokens) != 1 or not secrets.compare_digest(tokens[0].encode(), server.token.encode())):
            self._focus_reply(403, "Origin or token rejected")
            return
        try:
            lengths = self.headers.get_all("Content-Length") or []
            if (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal()
                    or self.headers.get("Transfer-Encoding")):
                raise ValueError
            length = int(lengths[0])
            if not 0 < length <= 4096:
                raise ValueError
            body = json.loads(self.rfile.read(length))
            fields = {"terminal_id", "id", "run_id", "batch_id", "scope"}
            if (not isinstance(body, dict) or not body.get("terminal_id")
                    or any(key not in fields or not isinstance(value, str) for key, value in body.items())
                    or body.get("scope", "repo") != "repo"):
                raise ValueError
        except (ValueError, TimeoutError):
            self._focus_reply(400, "Invalid focus request")
            return
        method = None
        try:
            snapshot = server.snapshot(
                run_id=body.get("run_id"), batch_id=body.get("batch_id"), repo=body.get("scope") == "repo",
            )
            matches = [node for node in snapshot["nodes"] if node["kind"] == "attempt"
                       and node["data"].get("terminal_id") == body["terminal_id"]
                       and ("id" not in body or node["id"] == body["id"])]
            if len(matches) != 1:
                self._focus_reply(404, "Unknown or ambiguous terminal")
                return
            node = matches[0]
            live = graph._live_state((GraphNode.from_dict(node),))
            terminal = (live.get("terminals") or {}).get(node["id"], {})
            target = _local_terminal(node, terminal)
            if not target:
                self._focus_reply(409, _UNAVAILABLE)
                return
            address, pane = target
            method, args = ("pane.focus", {"pane": pane}) if pane else ("agent.focus", {"terminal": address})
            if server.focus_callback is not None:
                ok = server.focus_callback(address, pane) is not False
                detail = "已跳转" if ok else "Herdr focus failed"
            else:
                method, result = _invoke_focus(method, args)
                ok = result.returncode == 0
                detail = "已跳转" if ok else (result.stderr.strip() or result.stdout.strip() or "Herdr focus failed")[:500]
            self._focus_reply(200 if ok else 502, detail, method)
        except (ValueError, FileNotFoundError):
            self._focus_reply(404, "Unknown scope or terminal", method)
        except (OSError, subprocess.SubprocessError, sqlite3.Error):
            self._focus_reply(502, "Herdr focus unavailable", method)


def serve_viz_ui(
    *, db_path: Path | None = None, run_id: str | None = None, batch_id: str | None = None,
    repo_path: str | None = None, host: str = "127.0.0.1", port: int = 0, open_browser: bool = True,
    idle_timeout_secs: int = 0, config_enabled: bool = True,
) -> int:
    with create_viz_server(
        db_path=db_path, run_id=run_id, batch_id=batch_id, repo_path=repo_path, host=host, port=port,
        config_enabled=config_enabled, media_enabled=True,
    ) as server:
        main_thread = threading.current_thread() is threading.main_thread()
        previous = signal.signal(signal.SIGTERM, lambda *_: server.stop_event.set()) if main_thread else None
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .1}, daemon=True)
        thread.start()
        try:
            url = server.origin + "/"
            print(url, flush=True)
            if open_browser:
                webbrowser.open(url)
            while not server.stop_event.wait(.25 if idle_timeout_secs else None):
                if idle_timeout_secs and server.idle_for(idle_timeout_secs):
                    break
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
            thread.join()
            if main_thread:
                signal.signal(signal.SIGTERM, previous)
    return 0


_GRAPH_CSS = """
.scene { font-family: system-ui, sans-serif; }
.guide { stroke:#263440; stroke-dasharray:3 5; }
.guide-label { fill:#9eafbd; font: 600 11px ui-monospace, monospace; letter-spacing:1px; }
.lane { fill:#131d26; stroke:#273641; }
.edge { fill:none; stroke:#647789; stroke-width:1.6; }
.edge.blocked { stroke:#e18183; stroke-dasharray:6 5; }
.edge.assignment { stroke:#4b6577; stroke-dasharray:3 5; }
.edge.mention { stroke:#79a9ba; }
.edge-label { font: 600 11px ui-monospace,monospace; fill:#aed5df; paint-order:stroke; stroke:#0e161e; stroke-width:5px; }
.arrow { fill:#647789; }
.arrow-blocked { fill:#e18183; }
.arrow-mention { fill:#79a9ba; }
.node { --status:#8b9aa8; }
.node.running { --status:#76c4ea; }
.node.good { --status:#6fd0a7; }
.node.bad { --status:#ed9391; }
.node.wait { --status:#e6bc79; }
.node.evidence { --status:#9cafd9; }
.node .card { fill:#18242e; stroke:#344655; stroke-width:1.2; }
.node.gate .card { fill:#1b2935; stroke:var(--status); }
.node.best .card { fill:#17332e; stroke:#6fd0a7; stroke-width:1.8; }
.node:hover .card, .node:focus-visible .card, .node.selected .card { stroke:#a4daec; stroke-width:2; }
.node { outline:none; cursor:pointer; }
.node .status-dot, .node .status-text { fill:var(--status); }
.node.running .status-dot { animation:pulse 2.6s ease-in-out infinite; }
.node .title { fill:#edf3f7; font-weight:650; font-size:14px; }
.node .metadata { fill:#afbfca; font:11px ui-monospace, monospace; }
.node .status-text { font:600 10px ui-monospace, monospace; }
@keyframes pulse { 50% { opacity:.45 } }
@media(prefers-reduced-motion:reduce) { .node.running .status-dot { animation:none } }
"""

_CSS = """
:root { color-scheme:dark; --base:#0e161e; --panel:#141f29; --raised:#1a2834; --line:#2d3d4a;
  --ink:#edf3f7; --muted:#acbdca; --accent:#a4daec; --green:#7bd5ab; --amber:#e6bc79;
  font:14px system-ui,sans-serif; }
* { box-sizing:border-box; }
body { margin:0; height:100vh; height:100dvh; display:flex; flex-direction:column; color:var(--ink); background:var(--base); }
header,.toolbar,.wave-band { display:flex; gap:12px; align-items:center; padding:10px 18px; border-bottom:1px solid var(--line); }
header,.wave-band { background:#121c25; }
header { min-height:58px; flex-wrap:wrap; }
.brand { display:flex; align-items:center; gap:9px; font-size:16px; font-weight:720; white-space:nowrap; }
.brand svg { color:var(--accent); }
.scope { flex:1; min-width:130px; max-width:360px; }
header .exports { margin-left:auto; display:flex; gap:7px; }
button,input,select,.config-link { font:inherit; color:var(--ink); background:var(--raised); border:1px solid var(--line);
  border-radius:6px; padding:6px 10px; min-height:33px; }
button { cursor:pointer; white-space:nowrap; }
.config-link { display:inline-flex; align-items:center; text-decoration:none; white-space:nowrap; }
button:hover,.config-link:hover { border-color:#6b879a; }
:focus-visible { outline:2px solid var(--accent); outline-offset:2px; }
button:disabled { opacity:.55; cursor:default; }
.connection,.mono { font:600 11px ui-monospace,monospace; letter-spacing:.45px; }
.connection { color:var(--muted); display:flex; align-items:center; gap:6px; }
.connection::before { content:""; background:currentColor; width:6px; height:6px; border-radius:50%; }
.connection[data-state="LIVE"] { color:var(--green); }
.connection[data-state="RECONNECTING"] { color:var(--amber); }
.wave-band { min-height:69px; }
.wave-band > span { color:var(--muted); }
#pipe { display:flex; align-items:center; gap:8px; overflow-x:auto; padding:3px; scrollbar-width:thin; }
.wave { text-align:left; font:600 12px ui-monospace,monospace; display:grid; gap:3px; }
.wave[aria-pressed="true"] { border-color:#87c2d6; background:#213846; }
.wave small { color:var(--muted); display:block; max-width:180px; overflow:hidden; text-overflow:ellipsis; }
.handoff { color:var(--accent); text-align:center; font:10px ui-monospace,monospace; flex:none; }
.handoff b { display:block; font-size:15px; font-weight:400; line-height:12px; }
.divider { background:var(--line); height:23px; width:1px; margin:0 3px; flex:none; }
.toolbar { min-height:53px; flex-wrap:wrap; background:var(--panel); }
#overview { color:var(--ink); border:0; background:transparent; padding-left:0; font-weight:670; max-width:min(40vw,440px);
  overflow:hidden; text-overflow:ellipsis; }
#stats { color:var(--muted); margin-right:auto; }
.tools { display:flex; align-items:center; gap:6px; flex-wrap:wrap; }
#search { width:155px; }
#zoom { text-align:center; min-width:40px; color:var(--muted); }
.workspace { position:relative; flex:1; min-height:0; display:grid; grid-template-columns:minmax(0,1fr) auto; }
.canvas { position:relative; min-width:0; min-height:0; overflow:hidden; background-image:radial-gradient(#283541 1px,transparent 1px);
  background-size:20px 20px; }
#graph { display:block; width:100%; height:100%; touch-action:none; cursor:grab; }
#graph.dragging { cursor:grabbing; }
#empty { position:absolute; inset:20% 10% auto; text-align:center; color:var(--muted); pointer-events:none; }
footer { display:flex; gap:12px; flex-wrap:wrap; min-height:32px; align-items:center; color:var(--muted);
  background:var(--panel); border-top:1px solid var(--line); padding:5px 18px; font-size:11px; }
.legend { display:flex; gap:5px; align-items:center; }
.legend i { width:6px; height:6px; border-radius:50%; background:var(--dot,#8b9aa8); }
#inspector { background:var(--panel); width:clamp(280px,28vw,390px); padding:16px; overflow:auto; border-left:1px solid var(--line); }
#inspector h2 { font-size:18px; margin:4px 37px 4px 0; overflow-wrap:anywhere; }
#inspector h3 { font-size:13px; margin:18px 0 7px; color:var(--ink); }
.inspector-head { position:relative; }
#close-inspector { position:absolute; top:0; right:0; }
.inspector-meta,.muted { color:var(--muted); }
.inspector-meta { font:11px ui-monospace,monospace; overflow-wrap:anywhere; }
#inspector dl { margin:14px 0; }
#inspector dt { color:var(--muted); font-size:11px; margin:9px 0 2px; }
#inspector dd { margin:0; overflow-wrap:anywhere; white-space:pre-wrap; font-size:13px; }
#inspector dd pre { margin:0; white-space:pre-wrap; font:11px/1.6 ui-monospace,monospace; }
#inspector.has-media { width:clamp(320px,36vw,560px); }
#ui-media { border-top:1px solid var(--line); margin-top:14px; padding-top:12px; display:grid; gap:10px; }
.ui-badges { display:flex; flex-wrap:wrap; gap:6px; align-items:center; }
.ui-badge { font:700 11px ui-monospace,monospace; padding:2px 8px; border-radius:10px; border:1px solid var(--line); color:var(--muted); }
.ui-badge.bad { color:#ed9391; border-color:#ed9391; } .ui-badge.wait { color:#e6bc79; border-color:#e6bc79; }
.ui-badge.good { color:#6fd0a7; border-color:#6fd0a7; } .ui-badge.stale { color:#0e161e; background:#e6bc79; border-color:#e6bc79; }
#ui-media video { width:100%; aspect-ratio:16/9; background:#000; border-radius:6px; }
.ui-note { color:var(--muted); font-size:12px; margin:0; overflow-wrap:anywhere; }
.ui-frames { display:flex; gap:6px; overflow-x:auto; padding-bottom:4px; scrollbar-width:thin; }
.ui-frames button { flex:none; padding:2px; min-height:0; line-height:0; }
.ui-frames img { width:96px; height:auto; min-height:40px; background:#0e161e; display:block; }
.ui-frames .name { line-height:1.4; font:11px ui-monospace,monospace; padding:3px 6px; }
.ui-findings { display:grid; gap:5px; }
.ui-finding { text-align:left; white-space:normal; font-size:12px; display:flex; gap:6px; align-items:baseline; overflow-wrap:anywhere; }
.ui-finding b { font:700 10px ui-monospace,monospace; flex:none; }
.ui-finding.P0 b { color:#ed9391; } .ui-finding.P1 b { color:#e6bc79; }
.ui-criteria { display:grid; gap:6px; }
.ui-criterion { display:grid; gap:3px; justify-items:start; padding:6px 0; border-top:1px solid var(--line); }
.ui-criterion-text { margin:0; font-size:13px; }
.ui-quote { margin:0; color:var(--muted); font-size:12px; }
#inspector .focus { color:#0d2630; background:var(--accent); border-color:var(--accent); font-weight:650; }
.event-list { list-style:none; padding:0; margin:0; }
.event-list li { border-top:1px solid var(--line); padding:7px 0; overflow-wrap:anywhere; }
.event-list time { display:block; font-size:10px; color:var(--muted); }
#feedback { position:absolute; bottom:15px; left:15px; margin-right:15px; background:#223546; border:1px solid #577284;
  border-radius:6px; padding:8px 12px; color:var(--ink); z-index:2; }
[hidden] { display:none !important; }
@media(max-width:760px) {
  header,.toolbar,.wave-band,footer { padding-left:10px; padding-right:10px; gap:8px; }
  #inspector { position:absolute; inset:0 0 0 auto; z-index:1; max-width:90%; box-shadow:-10px 0 24px #0005; }
  #overview { max-width:60vw; } #stats { margin-right:0; }
  .tools { width:100%; } #search { flex:1; width:85px; min-width:85px; }
}
"""

_ARROW_DEFS = """<defs>
<marker id="arrow" viewBox="0 0 9 8" markerWidth="9" markerHeight="8" refX="8" refY="4" orient="auto"><path class="arrow" d="M0 0L9 4L0 8z"/></marker>
<marker id="arrow-blocked" viewBox="0 0 9 8" markerWidth="9" markerHeight="8" refX="8" refY="4" orient="auto"><path class="arrow-blocked" d="M0 0L9 4L0 8z"/></marker>
<marker id="arrow-mention" viewBox="0 0 9 8" markerWidth="9" markerHeight="8" refX="8" refY="4" orient="auto"><path class="arrow-mention" d="M0 0L9 4L0 8z"/></marker>
</defs>"""

_UI = """
<header>
  <span class="brand"><svg width="20" height="20" viewBox="0 0 20 20" aria-hidden="true"><path fill="none" stroke="currentColor" stroke-width="1.5" d="M4 10h4l4-5h4M8 10l4 5h4"/><circle cx="3" cy="10" r="2" fill="currentColor"/><circle cx="16" cy="5" r="2" fill="currentColor"/><circle cx="16" cy="15" r="2" fill="currentColor"/></svg>Herdr Flow</span>
  <select class="scope" id="scope" aria-label="切换仓库视图、Run 或 Batch" hidden></select>
  <span class="connection" id="connection" role="status" data-state="OFFLINE">OFFLINE</span>
  <div class="exports"><button id="export-html">导出离线 HTML</button><button id="export-svg">导出 SVG</button></div>
</header>
<nav class="wave-band" aria-label="运行血缘" hidden><span class="mono">PIPE</span><div id="pipe"></div></nav>
<div class="toolbar" aria-label="图形工具">
  <button id="overview" title="查看当前 Wave 或 Batch 的详情"></button><span id="stats" class="mono"></span>
  <div class="tools">
    <input id="search" type="search" placeholder="搜索节点" aria-label="搜索节点">
    <select id="status" aria-label="按状态筛选"><option value="">全部状态</option></select>
    <button id="fit" title="缩放以显示完整拓扑">Fit</button><button id="reset" title="恢复初始位置及 100% 缩放">Reset</button>
    <output id="zoom" class="mono" aria-label="缩放比例">100%</output>
  </div>
</div>
<main class="workspace">
  <section class="canvas" aria-label="拓扑画布">
    <svg id="graph" xmlns="http://www.w3.org/2000/svg" aria-label="运行拓扑图" role="group">@ARROWS@<g id="scene" class="scene"></g></svg>
    <p id="empty" hidden></p>
  </section>
  <aside id="inspector" aria-label="节点检查器" hidden><div id="inspector-body"></div><section id="ui-media" hidden></section></aside>
  <p id="feedback" role="status" hidden></p>
</main>
<footer>
  <span class="legend"><i style="--dot:#76c4ea"></i>运行中</span><span class="legend"><i style="--dot:#6fd0a7"></i>完成</span>
  <span class="legend"><i style="--dot:#ed9391"></i>失败</span><span class="legend"><i style="--dot:#e6bc79"></i>等待 / 暂停</span>
  <span class="legend"><i></i>未开始</span><span>滚轮缩放 · 拖拽平移</span>
</footer>
""".replace("@ARROWS@", _ARROW_DEFS)

_VIEW_JS = r"""
"use strict";
const $ = id => document.getElementById(id);
const esc = value => String(value ?? "").replace(/[&<>"']/g, c =>
  ({"&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;", "'":"&#39;"})[c]);
const safeJSON = value => JSON.stringify(value).replace(/[<>&]/g, c => "\\u00" + c.charCodeAt(0).toString(16));
const short = (value, limit=30) => {
  const chars = Array.from(String(value ?? ""));
  let width = 0;
  const end = chars.findIndex(char => (width += char.codePointAt(0) > 255 ? 2 : 1) > limit);
  return end < 0 ? chars.join("") : chars.slice(0, end).join("") + "…";
};
const hex = value => short(value, 12);
const cardW = 224, cardH = 88, columnW = 300, rowH = 110, pad = 40;
const graphView = $("graph"), scene = $("scene"), inspector = $("inspector");
const inspectorBody = $("inspector-body"), uiMedia = $("ui-media");
let mediaUrl = null, mediaKey = "";
const pageTemplate = document.documentElement.cloneNode(true);
const statusGroups = {
  running: "running claimed active working live",
  good: "completed delivered verified accepted integrated pass Best unique_pass done consumed ready match_pass closed",
  bad: "failed fail blocked cancelled error timeout mismatch match_fail",
  wait: "preflight paused pending waiting awaiting_closeout inconclusive stale available",
  evidence: "frozen",
};
const details = {
  runner:"Runner", host:"Host", role:"角色", branch:"Branch", allowed_paths:"Allowed Paths",
  owned_paths:"Owned Paths", base_sha:"Base SHA", subject_sha:"Subject SHA", accepted_sha:"Accepted SHA",
  snapshot_sha:"Snapshot SHA", verify_status:"硬验证状态", verify_results:"硬验证结果", decision:"Verdict",
  verdict_id:"Verdict ID", score:"分数", blocked_by:"阻塞上游", hypothesis:"Hypothesis",
  outcome:"结果", winner_attempt_id:"Best Attempt", terminal_id:"Terminal ID", recent_events:"最新事件",
};
let state, nodeMap, rootId, selectedId, model, topology, feedbackTimer;
let scale = 1, panX = pad, panY = pad, moved = false;
let terminalAction = null;
let exportSnapshot = () => state;

function statusClass(status) {
  return Object.keys(statusGroups).find(group => statusGroups[group].split(" ").includes(status)) || "";
}

function ownerRoot(node) {
  while (node?.owner && nodeMap.has(node.owner)) node = nodeMap.get(node.owner);
  return node?.id;
}

function runOrder(a, b) {
  return (a.data.created_at || "").localeCompare(b.data.created_at || "") || a.id.localeCompare(b.id);
}

function pipeButtons() {
  const roots = [...nodeMap.values()].filter(n => n.kind === "run" || n.kind === "batch").sort(runOrder);
  const incoming = new Map();
  const outgoing = new Map(roots.map(node => [node.id, []]));
  for (const edge of state.edges.filter(e => e.kind === "continues")) {
    if (!outgoing.has(edge.from) || !outgoing.has(edge.to)) continue;
    incoming.set(edge.to, edge);
    outgoing.get(edge.from).push(nodeMap.get(edge.to));
  }
  const ordered = [], seen = new Set();
  function visit(node) {
    if (seen.has(node.id)) return;
    seen.add(node.id);
    ordered.push(node);
    outgoing.get(node.id).sort(runOrder).forEach(visit);
  }
  roots.filter(node => !incoming.has(node.id)).forEach(visit);
  roots.forEach(visit);
  const waves = new Map(ordered.filter(n => n.kind === "run").map((node, i) => [node.id, i + 1]));
  const keys = {next:"Next", verdict:"Verdict", sha_handoff:"SHA"};
  const pipe = $("pipe"), scroll = pipe.scrollLeft;
  pipe.innerHTML = ordered.map((node, i) => {
    const edge = incoming.get(node.id);
    const basis = edge?.data || {};
    const provenance = keys[basis.provenance];
    const upstream = edge && ordered[i - 1]?.id !== edge.from ? "W" + waves.get(edge.from) + " " : "";
    const connector = provenance ? `<span class="handoff" title="${esc([provenance, basis.ref_id,
      basis.subject_sha || basis.snapshot_sha].filter(Boolean).join(" · "))}">${upstream}${provenance}<b>⟶</b></span>`
      : (i ? '<span class="divider" aria-hidden="true"></span>' : "");
    const title = node.kind === "batch" ? "Batch" : "W" + waves.get(node.id) + " " + node.data.formation;
    return connector + `<button class="wave" data-wave="${esc(node.id)}" aria-pressed="${node.id === rootId}"
      title="${esc(node.label)}">${esc(title)}<small>${esc(node.label)}</small></button>`;
  }).join("");
  pipe.parentElement.hidden = !ordered.length;
  pipe.scrollLeft = scroll;
}

function displayNodes(root) {
  const nodes = [...nodeMap.values()].filter(node => node.id !== root.id && ownerRoot(node) === root.id);
  const owned = new Set(nodes.map(node => node.id));
  for (const edge of state.edges) {
    const external = nodeMap.get(edge.from);
    if (owned.has(edge.to) && (edge.kind === "compares" || edge.kind === "consumes")
        && external && !owned.has(external.id)) {
      nodes.push(external);
      owned.add(external.id);
    }
  }
  return nodes.length ? nodes : [root];
}

function columns(mode, nodes, edges) {
  const byKind = kind => nodes.filter(node => node.kind === kind);
  const attempts = byKind("attempt"), checkpoints = byKind("checkpoint"), verdicts = byKind("verdict");
  if (mode === "decompose") {
    const tasks = byKind("task"), layers = [...new Set(tasks.map(node => node.data.layer || 0))].sort((a,b) => a-b);
    const planned = layers.map(layer => [`Layer ${layer}`, tasks.filter(node => (node.data.layer || 0) === layer)
      .flatMap(task => [task, ...attempts.filter(attempt => attempt.owner === task.id)])]);
    return [...planned, ["其他节点", nodes.filter(node => !tasks.includes(node) && !tasks.some(task => task.id === node.owner))]];
  }
  if (mode === "race") {
    return [["冻结基线",byKind("snapshot")], ["候选",attempts], ["Selection",byKind("selection")], ["Verdict",verdicts], ["任务",byKind("task")]];
  }
  if (mode === "audit") {
    const comparison = byKind("comparison");
    const mainIds = new Set(comparison.map(node => node.data.mainline_verdict_id));
    const isMain = node => node.data.kind === "mainline" || mainIds.has(node.data.verdict_id);
    return [["冻结 SHA",byKind("snapshot")], ["审计员 / 主线判决",[...attempts, ...verdicts.filter(isMain)]],
      ["独立审计判决",verdicts.filter(node => !isMain(node))], ["Comparison",comparison]];
  }
  if (mode === "relay") {
    const source = new Map(edges.filter(edge => edge.kind === "produces").map(edge => [edge.to, edge.from]));
    const incoming = new Map(edges.filter(edge => edge.kind === "consumes").map(edge => [edge.to, edge.from]));
    const ordered = [], placed = new Set(), byId = new Map(nodes.map(node => [node.id, node]));
    function place(node) {
      if (!node || placed.has(node.id)) return;
      placed.add(node.id);
      place(byId.get(incoming.get(node.id) || source.get(node.id)));
      ordered.push([node.kind === "checkpoint" ? `Checkpoint ${node.data.round || ""}` : "Relay", [node]]);
      if (node.kind === "attempt") checkpoints.filter(checkpoint => source.get(checkpoint.id) === node.id)
        .sort((a,b) => (a.data.round || 0) - (b.data.round || 0)).forEach(place);
    }
    attempts.sort(runOrder).forEach(place);
    checkpoints.forEach(place);
    return [...ordered, ["Verdict",verdicts]];
  }
  if (mode === "pair") return [];
  return [["任务",byKind("task")], ["Worker",attempts], ["产物",nodes.filter(node => !["task","attempt"].includes(node.kind))]];
}

function layout(root) {
  const mode = root.kind === "batch" ? "batch" : root.data.formation;
  const nodes = displayNodes(root), positions = new Map();
  const ids = new Set(nodes.map(node => node.id));
  const edges = state.edges.filter(edge => ids.has(edge.from) && ids.has(edge.to));
  const assignments = mode === "batch" || mode === "decompose" ? nodes.filter(node =>
    node.kind === "attempt" && ids.has(node.owner)).map(node =>
    ({kind:"assignment", id:"assignment/" + node.id, from:node.owner, to:node.id})) : [];
  edges.push(...assignments);
  if (mode === "audit") {
    const frozen = nodes.find(node => node.kind === "snapshot");
    if (frozen?.data.subject_sha) {
      for (const verdict of nodes.filter(node => node.kind === "verdict" && node.data.kind === "mainline"
        && node.data.subject_sha === frozen.data.subject_sha)) {
        edges.push({kind:"from_base", id:"mainline/" + verdict.id, from:frozen.id, to:verdict.id});
      }
    }
  }
  let guides = "", width, height;
  if (mode === "pair") {
    const driver = nodes.filter(n => n.data.role === "driver");
    const navigator = nodes.filter(n => n.data.role === "navigator");
    const others = nodes.filter(n => !driver.includes(n) && !navigator.includes(n));
    const lanes = [["Driver",driver], ["Navigator",navigator], ...(others.length ? [["其他节点",others]] : [])];
    const laneWidth = Math.max(1, ...lanes.map(([,entries]) => entries.length)) * columnW;
    const exchanges = edges.filter(edge => edge.kind === "mention").sort((a,b) => a.data.seq - b.data.seq);
    width = 2 * pad + laneWidth + (exchanges.length ? 75 + 25 * exchanges.length : 0);
    height = lanes.length * 152 + 2 * pad;
    guides = lanes.map(([name,entries], row) => {
      const y = pad + row * 152;
      entries.forEach((node, col) => positions.set(node.id, [pad + 16 + col * columnW, y + 37]));
      return `<rect class="lane" x="${pad}" y="${y}" width="${width-2*pad}" height="138" rx="9"/>
        <text class="guide-label" x="${pad+16}" y="${y+22}">${name}</text>`;
    }).join("");
    exchanges.forEach((edge, i) => positions.set(edge.id, [pad + laneWidth + 25 + i * 25, 0]));
  } else {
    const groups = columns(mode,nodes,edges).filter(([,entries]) => entries.length);
    const placed = new Set(groups.flatMap(([,entries]) => entries.map(node => node.id)));
    const leftover = nodes.filter(node => !placed.has(node.id));
    if (leftover.length) groups.push(["其他节点",leftover]);
    const rows = Math.max(1, ...groups.map(([,entries]) => entries.length));
    width = groups.length * columnW + pad * 2 - (columnW - cardW);
    height = rows * rowH + pad * 2 + 27;
    guides = groups.map(([name,entries], col) => {
      const x = pad + col * columnW;
      const offset = (rows - entries.length) * rowH / 2;
      entries.forEach((node, row) => positions.set(node.id, [x, pad + 28 + offset + row * rowH]));
      return `<text class="guide-label" x="${x}" y="${pad}">${esc(name)}</text>
        <path class="guide" d="M${x} ${pad+9}h${cardW}"/>`;
    }).join("");
  }
  return {nodes, edges, positions, guides, width, height, root};
}

function relation(edge) {
  const {positions} = model;
  const [ax, ay] = positions.get(edge.from), [bx, by] = positions.get(edge.to);
  if (edge.kind === "mention") {
    const seq = edge.data.seq;
    const x = positions.get(edge.id)[0], y1 = ay+25, y2 = by+64;
    return `<path class="edge mention" d="M${ax+cardW} ${y1} C${x} ${y1} ${x} ${y2} ${bx+cardW+3} ${y2}"
      marker-end="url(#arrow-mention)"><title>${esc("Mention #" + seq + (edge.data.acknowledged ? " · 已确认" : ""))}</title></path>
      <text class="edge-label" x="${(ax+bx+2*cardW)/8+3*x/4}" y="${(y1+y2)/2-5}" text-anchor="middle">#${esc(seq)}</text>`;
  }
  const blocked = edge.kind === "depends_on" &&
    (nodeMap.get(edge.to).data.blocked_by || []).includes(nodeMap.get(edge.from).data.task_id);
  const name = blocked ? "blocked_by" : edge.kind;
  const className = blocked ? "blocked" : edge.kind === "assignment" ? "assignment" : "";
  if (ax === bx) {
    const x = ax + cardW + 2, turn = x + 48;
    return `<path class="edge ${className}" d="M${x} ${ay+47} C${turn} ${ay+47} ${turn} ${by+38} ${x} ${by+38}"
      marker-end="url(#arrow${blocked ? "-blocked" : ""})"><title>${esc(name)}</title></path>`;
  }
  const forward = bx > ax, x1 = forward ? ax + cardW : ax;
  const x2 = forward ? bx-3 : bx+cardW+3, mid = (x1+x2)/2;
  return `<path class="edge ${className}" d="M${x1} ${ay+44} C${mid} ${ay+44} ${mid} ${by+44} ${x2} ${by+44}"
    marker-end="url(#arrow${blocked ? "-blocked" : ""})"><title>${esc(name)}</title></path>`;
}

function card(node) {
  const data = node.data, [x,y] = model.positions.get(node.id);
  const gate = ["selection","comparison","checkpoint","snapshot"].includes(node.kind);
  const best = node.status === "Best" || node.status === "unique_pass" || (node.kind === "attempt"
    && data.attempt_id && model.nodes.some(n => n.kind === "selection" && n.data.winner_attempt_id === data.attempt_id));
  const comparison = {match_pass:"=",match_fail:"=",mismatch:"!=",stale:"stale"};
  let title = {snapshot:"冻结快照", checkpoint:"Checkpoint", comparison:"Comparison", selection:"Selection"}[node.kind] || node.label;
  if (node.kind === "comparison" && comparison[node.status]) title += "  " + comparison[node.status];
  if (node.kind === "snapshot" || node.kind === "checkpoint") title += "  " + hex(data.snapshot_sha || data.subject_sha);
  const facts = [
    [data.runner, data.verify_status && "verify " + data.verify_status, data.score != null && "score " + data.score].filter(Boolean).join(" · "),
    data.hypothesis || (node.kind === "task" && data.blocked_by?.length ? "blocked by " + data.blocked_by.join(", ") : ""),
  ].filter(Boolean);
  if (node.kind === "verdict") facts.push([data.kind, hex(data.subject_sha)].filter(Boolean).join(" · "));
  if (node.kind === "checkpoint" && data.round) facts.push("Round " + data.round);
  const status = best && node.status !== "Best" ? "Best · " + node.status : node.status;
  return `<g class="node ${statusClass(node.status)} ${gate?"gate":""} ${best?"best":""} ${selectedId===node.id?"selected":""}"
    transform="translate(${x} ${y})" data-id="${esc(node.id)}" tabindex="0" role="button" aria-label="${esc(title+" · "+status)}">
      <title>${esc([node.label, status, ...facts].join("\n"))}</title>
      <rect class="card" width="${cardW}" height="${cardH}" rx="8"/>
      <circle class="status-dot" cx="14" cy="16" r="3"/>
      <text class="status-text" x="24" y="20">${esc(short(status,26))}</text>
      <text class="title" x="12" y="41">${esc(short(title,26))}</text>
      ${facts.slice(0,2).map((fact,i) => `<text class="metadata" x="12" y="${59+i*15}">${esc(short(fact,31))}</text>`).join("")}
    </g>`;
}

function renderScene() {
  if (!model) {
    scene.innerHTML = "";
    $("empty").textContent = "当前仓库暂无运行记录";
    $("empty").hidden = false;
    return;
  }
  const search = $("search").value.trim().toLowerCase(), status = $("status").value;
  const visible = model.nodes.filter(node => (!search || JSON.stringify(node).toLowerCase().includes(search))
    && (!status || node.status === status));
  const ids = new Set(visible.map(n => n.id));
  $("empty").textContent = "没有匹配的节点";
  $("empty").hidden = !!visible.length;
  scene.innerHTML = model.guides + model.edges.filter(edge => ids.has(edge.from) && ids.has(edge.to)).map(relation).join("")
    + visible.map(card).join("");
  $("stats").textContent = `${visible.length}/${model.nodes.length} 节点 · ${model.root.status}`;
}

function apply(snapshot, waveId) {
  state = snapshot;
  nodeMap = new Map((state.nodes || []).map(node => [node.id,node]));
  state.edges ||= [];
  const roots = [...nodeMap.values()].filter(node => ["run","batch"].includes(node.kind)).sort(runOrder);
  const scope = roots.find(node => (node.data.run_id || node.data.batch_id) === state.scope?.id);
  const root = nodeMap.get(waveId || rootId) || scope || roots.findLast(node => node.kind === "run") || roots.at(-1);
  const changedWave = root?.id !== rootId;
  rootId = root?.id;
  if (changedWave) {
    selectedId = null;
    moved = false;
    $("status").value = "";
  }
  model = root ? layout(root) : null;
  const signature = model && JSON.stringify([[...model.positions], model.edges.map(edge => edge.id)]);
  const changed = signature !== topology;
  topology = signature;
  pipeButtons();
  $("overview").hidden = !root;
  $("overview").textContent = root?.label || "";
  $("overview").title = root?.label || "";
  if (!root) $("stats").textContent = "";
  const status = $("status").value;
  const statuses = [...new Set(model?.nodes.map(node => node.status) || [])].sort();
  $("status").innerHTML = '<option value="">全部状态</option>' + statuses.map(value =>
    `<option value="${esc(value)}">${esc(value)}</option>`).join("");
  if (statuses.includes(status)) $("status").value = status;
  renderScene();
  inspect(selectedId);
  if (changedWave || (changed && !moved)) fit();
}

function relatedAttempt(node) {
  if (node.kind === "attempt") return node;
  const key = node.data.active_attempt_id || node.data.attempt_id || node.data.winner_attempt_id;
  const run = ownerRoot(node);
  const children = [...nodeMap.values()].filter(item => item.kind === "attempt" && ownerRoot(item) === run);
  if (key) return children.find(item => item.data.attempt_id === key);
  if (node.kind !== "task") return undefined;
  const ownAttempts = children.filter(item => item.owner === node.id).sort(runOrder);
  return ownAttempts.at(-1);
}

function showFeedback(detail) {
  clearTimeout(feedbackTimer);
  $("feedback").textContent = detail;
  $("feedback").hidden = false;
  feedbackTimer = setTimeout(() => { $("feedback").hidden = true; }, 3500);
}

function inspect(id) {
  const previous = selectedId;
  const node = nodeMap.get(id);
  selectedId = node?.id;
  inspector.hidden = !node;
  for (const card of scene.querySelectorAll(".node")) card.classList.toggle("selected", card.dataset.id === selectedId);
  if (!node) {
    renderUiMedia(null);
    return;
  }
  const scroll = previous === selectedId ? inspector.scrollTop : 0;
  const attempt = relatedAttempt(node);
  const root = nodeMap.get(ownerRoot(node));
  const data = {...node.data};
  for (const field of ["runner","host","branch","terminal_id","subject_sha","verify_status","verify_results"]) {
    if ((data[field] == null || data[field] === "") && attempt?.data[field] != null) data[field] = attempt.data[field];
  }
  if (!data.base_sha && root?.data.base_sha) data.base_sha = root.data.base_sha;
  if (!data.allowed_paths?.length && nodeMap.get(node.owner)?.data.allowed_paths?.length)
    data.allowed_paths = nodeMap.get(node.owner).data.allowed_paths;
  const canFocus = terminalAction?.available(attempt);
  const fields = [...new Set([...Object.keys(details), ...Object.keys(data)])].filter(key =>
    key !== "recent_events" && key !== "ui_verify" && data[key] != null && data[key] !== "");
  const task = data.task_id, attemptId = data.attempt_id;
  const timeline = root?.data.recent_events || [];
  const eventKinds = {selection:["selection.decided","race_winner_selected"], comparison:["verdict.compared"]};
  const related = timeline.filter(event =>
    node.id === root.id || (attemptId && event.attempt_id === attemptId) || (!attemptId && task && event.task_id === task)
    || eventKinds[node.kind]?.includes(event.type));
  const events = (related.length ? related : timeline).slice(-12).reverse();
  const eventHeading = !related.length && events.length ? "当前 Wave 最新事件" : "最新事件";
  inspectorBody.innerHTML = `<div class="inspector-head"><h2>${esc(node.label || node.id)}</h2>
      <div class="inspector-meta">${esc(node.kind)} · ${esc(node.status)}</div><button id="close-inspector" aria-label="关闭检查器">×</button></div>
    <p>${canFocus ? '<button class="focus" id="focus">跳到 Herdr 终端 ↗</button>'
      : '<span class="muted">当前节点无可用本机 Herdr 终端</span>'}</p>
    <dl>${fields.map(key => `<dt>${esc(details[key] || key)}</dt><dd>${typeof data[key] === "object" ?
      `<pre>${esc(JSON.stringify(data[key],null,2))}</pre>` : esc(data[key])}</dd>`).join("")}</dl>
    <h3>${eventHeading}</h3>${events.length ? `<ol class="event-list">${events.map(event => `<li>
      <span class="mono">#${esc(event.seq)} ${esc(event.type)}</span><time>${esc(event.ts)} · ${esc(event.actor)}</time>
      </li>`).join("")}</ol>` : '<p class="muted">暂无关联事件</p>'}`;
  renderUiMedia(node);
  inspector.scrollTop = scroll;
  $("close-inspector").onclick = () => inspect(null);
  if (canFocus) $("focus").onclick = () => terminalAction.focus(attempt);
}

function mk(tag, className, text, attrs) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text != null) node.textContent = text;
  for (const [name, value] of Object.entries(attrs || {})) node.setAttribute(name, value);
  return node;
}

function fileSize(bytes) {
  if (!Number.isFinite(bytes)) return "";
  return bytes >= 1048576 ? (bytes / 1048576).toFixed(1) + " MB" : Math.max(1, Math.round(bytes / 1024)) + " KB";
}

function renderUiMedia(node) {
  const uv = node?.data?.ui_verify;
  const key = uv ? [node.id, uv.manifest_id, uv.decision, uv.stale, !!mediaUrl,
    JSON.stringify(uv.criteria_results ?? null), JSON.stringify(uv.secondary_review ?? null)].join("|") : "";
  inspector.classList.toggle("has-media", !!uv);
  if (key === mediaKey) return;
  mediaKey = key;
  uiMedia.replaceChildren();
  uiMedia.hidden = !uv;
  if (!uv) return;

  const badges = mk("div", "ui-badges");
  if (uv.p0) badges.append(mk("span", "ui-badge bad", "P0 ×" + uv.p0));
  if (uv.p1) badges.append(mk("span", "ui-badge wait", "P1 ×" + uv.p1));
  const verdict = {pass:["PASS","good"], fail:["FAIL","bad"]}[uv.decision] || ["INCONCLUSIVE","wait"];
  badges.append(mk("span", "ui-badge " + verdict[1], verdict[0]));
  if (uv.stale) badges.append(mk("span", "ui-badge stale", "STALE"));
  if (uv.reviewer) badges.append(mk("span", "ui-badge", uv.reviewer));
  uiMedia.append(mk("h3", "", "UI 视觉验证"), badges);
  const criteriaHost = mk("div", "ui-criteria-host");

  function paintReview(payload, nested) {
    if (!payload || typeof payload !== "object" || Array.isArray(payload)) return;
    let criteria = Array.isArray(payload.criteria_results) ? payload.criteria_results : null;
    let secondary = payload.secondary_review;
    if (nested) {
      if (!criteria && Array.isArray(payload.verdict?.criteria_results)) criteria = payload.verdict.criteria_results;
      if (!criteria && Array.isArray(payload.review?.criteria_results)) criteria = payload.review.criteria_results;
      if (!secondary) secondary = payload.verdict?.secondary_review || payload.review?.secondary_review;
    }
    if (secondary && typeof secondary === "object" && !Array.isArray(secondary) && Object.keys(secondary).length) {
      const who = [secondary.reviewer, secondary.runner_id, secondary.runner, secondary.cli,
        secondary.model_family, secondary.model_id].find(part => typeof part === "string" && part.trim());
      const decision = typeof secondary.decision === "string" ? secondary.decision
        : (typeof secondary.status === "string" ? secondary.status : "");
      const tone = decision === "pass" ? " good" : decision === "fail" ? " bad" : "";
      badges.append(mk("span", "ui-badge" + tone, ["双轨复核", who, decision].filter(Boolean).join(" · ")));
    }
    if (!criteria?.length) return;
    const list = mk("div", "ui-criteria");
    list.append(mk("p", "ui-note", "功能标准"));
    for (const item of criteria) {
      if (!item || typeof item !== "object") continue;
      const status = String(item.status || "unverified").toLowerCase();
      const mark = status === "pass" ? ["PASS", "good"] : status === "fail" ? ["FAIL", "bad"] : ["UNVERIFIED", "wait"];
      const row = mk("article", "ui-criterion");
      row.append(mk("span", "ui-badge " + mark[1], mark[0]));
      if (item.criterion != null && String(item.criterion)) row.append(mk("p", "ui-criterion-text", String(item.criterion)));
      const rawTs = item.timestamp_sec != null ? item.timestamp_sec : item.timestamp;
      const seconds = Number(rawTs);
      if (rawTs != null && rawTs !== "" && Number.isFinite(seconds))
        row.append(mk("time", "ui-note", "@" + seconds.toFixed(1) + "s"));
      if (item.evidence != null && String(item.evidence)) row.append(mk("q", "ui-quote", String(item.evidence)));
      list.append(row);
    }
    if (list.childElementCount > 1) criteriaHost.replaceChildren(list);
  }
  paintReview(uv, false);

  const playable = mediaUrl && uv.manifest_id;
  const videos = [uv.video, ...(uv.videos_alt || [])].filter(Boolean)
    .sort((a, b) => (b.media_type === "video/mp4") - (a.media_type === "video/mp4"));
  let video = null;
  if (playable && videos.length) {
    video = mk("video", "", null, {controls:"", preload:"metadata", playsinline:""});
    const poster = uv.keyframes?.[0];
    if (poster) video.setAttribute("poster", mediaUrl(uv, poster.entry));
    for (const item of videos) video.append(mk("source", "", null, {src:mediaUrl(uv, item.entry), type:item.media_type}));
    uiMedia.append(video);
  } else if (videos.length) {
    uiMedia.append(mk("p", "ui-note", "视频仅在本机 hflow ui 会话中可播放（runs/" + uv.run_id + "/artifacts/"
      + uv.manifest_id + "/" + (uv.video || videos[0]).name + "）"));
  } else {
    uiMedia.append(mk("p", "ui-note", "无视频（仅关键帧 / 遥测）"));
  }

  const seek = seconds => {
    if (!video || !Number.isFinite(seconds)) return;
    video.currentTime = Math.max(0, seconds);
    video.play()?.catch(() => {});
  };
  const frames = uv.keyframes || [];
  const stem = name => String(name || "").replace(/\.[^.]+$/, "");
  const frameTime = (name, index) => {
    const hit = (uv.findings || []).find(f => f.t_ms != null && f.frame && (f.frame === name || f.frame === stem(name)));
    if (hit) return hit.t_ms / 1000;
    const total = Number.isFinite(video?.duration) ? video.duration : (videos[0]?.duration_ms || 0) / 1000;
    return frames.length ? total * index / frames.length : 0;
  };
  if (frames.length) {
    const strip = mk("div", "ui-frames");
    frames.forEach((frame, index) => {
      if (!playable) {
        strip.append(mk("span", "name", frame.name));
        return;
      }
      const button = mk("button", "", null, {type:"button", title:frame.name, "aria-label":frame.name});
      button.append(mk("img", "", null, {src:mediaUrl(uv, frame.entry), alt:frame.name, loading:"lazy",
        decoding:"async", width:"96"}));
      button.onclick = () => seek(frameTime(frame.name, index));
      strip.append(button);
    });
    uiMedia.append(strip);
  }

  const telemetry = uv.telemetry || {};
  const summary = [["console.error","console_errors"], ["pageerror","page_errors"], ["req✗","failed_requests"],
    ["5xx","http_5xx"], ["CLS","cls"], ["a11y","a11y_violations"], ["overflow","overflow_elements"]]
    .filter(([, field]) => telemetry[field] != null).map(([label, field]) => label + " " + telemetry[field]);
  if (summary.length) uiMedia.append(mk("p", "ui-note mono", summary.join(" · ")));

  const rank = {P0:0, P1:1, P2:2};
  const findings = [...(uv.findings || [])].sort((a, b) => (rank[a.severity] ?? 3) - (rank[b.severity] ?? 3))
    .filter(f => f.severity !== "P2");
  if (findings.length) {
    const list = mk("div", "ui-findings");
    for (const finding of findings) {
      const when = [finding.frame, finding.t_ms != null ? "@" + (finding.t_ms / 1000).toFixed(1) + "s" : ""]
        .filter(Boolean).join(" ");
      const row = mk("button", "ui-finding " + finding.severity, null, {type:"button"});
      row.append(mk("b", "", finding.severity), mk("span", "", [when, finding.summary].filter(Boolean).join("  ")));
      row.onclick = () => {
        const index = frames.findIndex(frame => frame.name === finding.frame || stem(frame.name) === finding.frame);
        seek(finding.t_ms != null ? finding.t_ms / 1000 : index >= 0 ? frameTime(frames[index].name, index) : NaN);
      };
      list.append(row);
    }
    uiMedia.append(list);
  }

  if (criteriaHost.childElementCount) uiMedia.append(criteriaHost);
  const reviewEntry = uv.review && uv.review.entry;
  if (!("criteria_results" in uv) && !("secondary_review" in uv) && mediaUrl && reviewEntry != null) {
    const stamp = key;
    fetch(mediaUrl(uv, reviewEntry)).then(res => res.ok ? res.json() : null).then(body => {
      if (mediaKey !== stamp) return;
      paintReview(body, true);
      if (criteriaHost.childElementCount && !criteriaHost.isConnected) uiMedia.append(criteriaHost);
    }).catch(() => {});
  }

  for (const item of videos) {
    uiMedia.append(mk("p", "ui-note mono", [item.name, fileSize(item.size_bytes),
      item.sha256 ? "sha256 " + hex(item.sha256) : ""].filter(Boolean).join(" · ")));
  }
}

function transform() {
  scene.setAttribute("transform", `translate(${panX} ${panY}) scale(${scale})`);
  $("zoom").textContent = `${Math.round(scale*100)}%`;
}

function fit() {
  if (!model || !graphView.clientWidth || !graphView.clientHeight) return;
  const width = graphView.clientWidth, height = graphView.clientHeight;
  scale = Math.min(width / model.width, height / model.height, 1.15);
  panX = (width - model.width * scale) / 2;
  panY = (height - model.height * scale) / 2;
  moved = false;
  transform();
}

function reset() {
  scale = 1;
  panX = panY = 0;
  moved = true;
  transform();
}

function download(name, type, content) {
  const url = URL.createObjectURL(new Blob([content], {type}));
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

$("export-html").onclick = () => {
  const page = pageTemplate.cloneNode(true);
  page.querySelector("#snapshot-data").textContent = safeJSON({...exportSnapshot(), active_wave_id:rootId});
  page.querySelector("#live-config")?.remove();
  page.querySelector("#live-script")?.remove();
  page.querySelector("#open-config")?.remove();
  const badge = page.querySelector("#connection");
  badge.textContent = badge.dataset.state = "OFFLINE";
  download("hflow-snapshot.html", "text/html;charset=utf-8", "<!doctype html>\n" + page.outerHTML);
};
$("export-svg").onclick = () => {
  if (!model) return;
  const svg = graphView.cloneNode(true);
  const content = svg.querySelector("#scene");
  content.removeAttribute("transform");
  const style = document.createElementNS("http://www.w3.org/2000/svg", "style");
  style.textContent = $("graph-style").textContent;
  svg.prepend(style);
  content.querySelectorAll("[data-id]").forEach(n => {
    for (const attr of ["data-id","tabindex","role"]) n.removeAttribute(attr);
    n.classList.remove("selected");
  });
  svg.removeAttribute("id");
  const bounds = scene.getBBox();
  const width = Math.ceil(Math.max(model.width,bounds.x+bounds.width+16));
  const height = Math.ceil(Math.max(model.height,bounds.y+bounds.height+16));
  svg.setAttribute("width",width);
  svg.setAttribute("height",height);
  svg.setAttribute("viewBox",`0 0 ${width} ${height}`);
  const bg = document.createElementNS("http://www.w3.org/2000/svg", "rect");
  for (const [key,value] of Object.entries({width,height,fill:"#0e161e"})) bg.setAttribute(key,value);
  svg.insertBefore(bg,content);
  download("hflow-graph.svg", "image/svg+xml", new XMLSerializer().serializeToString(svg));
};

$("pipe").onclick = event => {
  const wave = event.target.closest("[data-wave]");
  if (wave) apply(state,wave.dataset.wave);
};
$("overview").onclick = () => inspect(rootId);
$("search").oninput = renderScene;
$("status").onchange = renderScene;
$("fit").onclick = fit;
$("reset").onclick = reset;
graphView.onwheel = event => {
  if (!model) return;
  event.preventDefault();
  const rect = graphView.getBoundingClientRect(), x = event.clientX-rect.left, y = event.clientY-rect.top;
  const delta = event.deltaY * (event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? 150 : 1);
  const next = Math.max(Math.min(scale,.025),Math.min(3,scale*Math.exp(-delta*.0015)));
  panX = x - (x-panX)*next/scale;
  panY = y - (y-panY)*next/scale;
  scale = next;
  moved = true;
  transform();
};
let drag = null, cancelClick = false;
graphView.onpointerdown = event => {
  if (event.button !== 0) return;
  cancelClick = false;
  drag = {id:event.pointerId, x:event.clientX, y:event.clientY, panX,panY};
};
graphView.onpointermove = event => {
  if (drag?.id !== event.pointerId) return;
  const dx = event.clientX-drag.x, dy = event.clientY-drag.y;
  if (!cancelClick && Math.hypot(dx,dy) < 4) return;
  graphView.setPointerCapture(event.pointerId);
  graphView.classList.add("dragging");
  cancelClick = moved = true;
  panX = drag.panX + dx;
  panY = drag.panY + dy;
  transform();
};
function endDrag(event) {
  if (drag?.id !== event.pointerId) return;
  drag = null;
  graphView.classList.remove("dragging");
}
window.addEventListener("pointerup",endDrag);
window.addEventListener("pointercancel",endDrag);
graphView.onclick = event => {
  const card = event.target.closest("[data-id]");
  if (card && !cancelClick) inspect(card.dataset.id);
};
graphView.onkeydown = event => {
  const card = event.target.closest("[data-id]");
  if (card && (event.key === "Enter" || event.key === " ")) {
    event.preventDefault();
    inspect(card.dataset.id);
  }
};
window.addEventListener("keydown", event => { if (event.key === "Escape") inspect(null); });
window.addEventListener("resize", () => { if (!moved) fit(); });
const initialSnapshot = JSON.parse($("snapshot-data").textContent);
apply(initialSnapshot, initialSnapshot.active_wave_id);
const focusParam = new URLSearchParams(location.search).get("focus");
if (focusParam && nodeMap.has(focusParam)) {
  const focusRoot = ownerRoot(nodeMap.get(focusParam));
  if (focusRoot && focusRoot !== rootId) apply(state, focusRoot);
  inspect(focusParam);
}
"""

_LIVE_JS = r"""
const config = JSON.parse($("live-config").textContent);
const scopeQuery = location.search;
function setConnection(status) {
  const badge = $("connection");
  badge.dataset.state = badge.textContent = status;
}
setConnection("RECONNECTING");
exportSnapshot = () => JSON.parse(JSON.stringify({...state, live:undefined}, (key, item) =>
  key === "api_token" || key === "focus_enabled" || key === "media_token" ? undefined : item));

if (config.media_token) {
  mediaUrl = (uv, entry) => "/api/artifact?" + new URLSearchParams({
    run_id:uv.run_id, manifest:uv.manifest_id, entry:String(entry), t:config.media_token,
  });
  renderUiMedia(nodeMap.get(selectedId));
}

if (config.focus_enabled) {
  const liveStates = new Set(["live","running","idle","working","done","ready","blocked","error","active"]);
  terminalAction = {
    available(node) {
      const data = node?.data, terminal = state.live?.terminals?.[node?.id];
      return data?.terminal_id && !data.terminal_id.includes("/") && terminal?.address && !terminal.address.includes("/")
        && [undefined,null,"","local","localhost","127.0.0.1"].includes(data.host)
        && !["headless","ssh_tmux"].includes(data.adapter) && liveStates.has(terminal.status);
    },
    async focus(node) {
      const focus = $("focus");
      if (focus?.disabled) return;
      if (focus) focus.disabled = true;
      const payload = {terminal_id:node.data.terminal_id,id:node.id};
      if (state.scope.kind === "repo") payload.scope = "repo";
      else payload[state.scope.kind + "_id"] = state.scope.id;
      try {
        const response = await fetch("/api/focus", {
          method:"POST", headers:{"Content-Type":"application/json","X-Hflow-Token":config.api_token},
          body:JSON.stringify(payload),
        });
        const result = await response.json();
        showFeedback(result.detail || (result.ok ? "已跳转" : "Herdr 跳转失败"));
      } catch {
        showFeedback("Herdr 跳转请求失败");
      } finally {
        if (focus) focus.disabled = false;
      }
    },
  };
  graphView.ondblclick = event => {
    const card = event.target.closest("[data-id]");
    if (!card || cancelClick || !terminalAction) return;
    const attempt = relatedAttempt(nodeMap.get(card.dataset.id));
    if (terminalAction.available(attempt)) terminalAction.focus(attempt);
  };
  inspect(selectedId);
}

const streams = new EventSource("/api/events" + scopeQuery);
streams.addEventListener("snapshot", event => {
  try {
    apply(JSON.parse(event.data));
    setConnection("LIVE");
  } catch (error) {
    console.error("无法显示运行快照", error);
  }
});
streams.onerror = () => setConnection("RECONNECTING");

async function loadIndex() {
  try {
    const response = await fetch("/api/index");
    if (!response.ok) return;
    const index = await response.json();
    const picker = $("scope"), selected = state.scope.kind === "repo" ? "?scope=repo" :
      "?" + new URLSearchParams({[state.scope.kind + "_id"]:state.scope.id});
    const inIndex = index.items.some(item => item.kind === state.scope.kind && item.id === state.scope.id);
    const options = [
      ["?scope=repo","当前仓库"],
      ...index.items.map(item => ["?" + new URLSearchParams({[item.kind + "_id"]:item.id}),
        (item.formation || "Batch") + " · " + item.label + " · " + item.status]),
    ];
    if (!inIndex && state.scope.kind !== "repo") options.push([selected,state.scope.id]);
    picker.replaceChildren(...options.map(([value,label]) => new Option(label,value)));
    picker.value = selected;
    picker.hidden = false;
    picker.onchange = () => { location.search = picker.value; };
  } catch {
    // The already-loaded graph remains browsable.
  }
}
loadIndex();
"""


def _csp(scripts: list[str] | tuple[str, ...]) -> str:
    return (
        "default-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'; "
        "style-src 'unsafe-inline'; img-src 'self'; media-src 'self'; connect-src 'self'; script-src "
        + (" ".join(
            "'sha256-" + base64.b64encode(hashlib.sha256(script.encode()).digest()).decode("ascii") + "'"
            for script in scripts
        ) or "'none'")
    )


_HTML_CSP = _csp((_VIEW_JS, _LIVE_JS))
_CONFIG_CSP = _csp(re.findall(r"<script>(.*?)</script>", config_ui._CONFIG_PAGE, re.S))


def render_standalone_html(
    snapshot: Record | GraphSnapshot, *, live_sse: bool = False, focus_enabled: bool = False,
    api_token: str = "", title: str | None = None, config_enabled: bool = False, media_token: str = "",
) -> str:
    """Embed a v1 snapshot as inert JSON in a standalone SVG viewer."""
    if isinstance(snapshot, GraphSnapshot):
        snapshot = snapshot.to_dict()
    title = html.escape(title or "Herdr Flow")
    if not live_sse:
        snapshot = {key: item for key, item in snapshot.items() if key != "live"}
    enabled = bool(live_sse and focus_enabled)
    live_config = {"focus_enabled": True, "api_token": api_token} if enabled else {}
    if live_sse and media_token:
        live_config["media_token"] = media_token
    config = _json(live_config)
    live = (f'<script id="live-config" type="application/json">{config}</script>'
            f'<script id="live-script">{_LIVE_JS}</script>') if live_sse else ""
    ui = _UI
    if live_sse and config_enabled:
        ui = ui.replace('<div class="exports">', '<div class="exports"><a id="open-config" class="config-link" '
                        'href="/config" target="_blank" rel="noopener">配置中心</a>', 1)
    return (
        '<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        f'<title>{title}</title><style>{_CSS}</style><style id="graph-style">{_GRAPH_CSS}</style>'
        f'</head><body>{ui}<script id="snapshot-data" type="application/json">{_json(_offline_data(snapshot))}</script>'
        f'<script>{_VIEW_JS}</script>{live}</body></html>'
    )


__all__ = ["VizWebServer", "create_viz_server", "render_standalone_html", "serve_viz_ui"]
