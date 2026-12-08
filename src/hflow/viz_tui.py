"""Read-only GraphSnapshot v1 renderer and terminal observer (stdlib only)."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
import codecs
import json
import os
import re
import selectors
import signal
import sys
import time
from typing import Any, Callable
import unicodedata


_SYMBOLS = {
    status: symbol
    for symbol, statuses in (
        ("+", "completed accepted integrated pass best unique_pass match_pass frozen ready closed done"),
        ("*", "running working claimed delivered verified preflight"),
        (".", "queued runnable planned pending paused awaiting_closeout idle"),
        ("!", "failed blocked error fail no_best mismatch stale timeout cancelled idle_no_ready failed_startup"),
    )
    for status in statuses.split()
}
_DONE = frozenset("completed accepted integrated pass".split())
# Strip control strings before removing individual control characters. A string
# can span lines (e.g. OSC titles or DCS), or be cut off by a terminal capture.
_ANSI = re.compile(
    r"(?:\x1b\]|\x9d)[\s\S]*?(?:\x07|\x1b\\|\x9c|\Z)"
    r"|(?:\x1b[P^_X]|[\x90\x98\x9e\x9f])[\s\S]*?(?:\x1b\\|\x9c|\Z)"
    r"|(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]"
    r"|\x1b[ -/]*[0-~]"
)
_EVIDENCE = (
    "role", "runner", "host", "terminal_id", "base_sha", "subject_sha", "snapshot_sha",
    "hypothesis", "verify_status", "verify_passed", "decision", "score", "verdict_id",
    "blocked_by", "allowed_paths", "owned_paths", "isolation", "branch", "ready_exists",
    "active_attempt_id", "accepted_sha", "next_checkpoint_id",
    "ui_verify_status", "ui_p0", "ui_p1", "ui_video",
)


def _clean(text: str, *, multiline: bool = False) -> str:
    text = _ANSI.sub("", text).replace("\r\n", "\n")
    return "".join(
        char if char == "\n" and multiline else " " if char in "\t\r\n  " else char
        for char in text
        if char in "\t\r\n" or unicodedata.category(char) not in {"Cc", "Cf", "Cs"}
    )


def _text(value: Any) -> str:
    if isinstance(value, (list, tuple)):
        return ", ".join(map(_text, value)) or "(none)"
    if isinstance(value, (dict, bool)):
        return _clean(json.dumps(value, ensure_ascii=False, sort_keys=True))
    return _clean(str(value))


def _columns(char: str) -> int:
    if unicodedata.category(char) in {"Mn", "Me"} or 0x1160 <= ord(char) <= 0x11FF:
        return 0
    # Count presentation selectors pessimistically, since VS16 can widen a glyph.
    return 2 if unicodedata.east_asian_width(char) in "WF" else 1


def _width(line: str) -> int:
    return sum(map(_columns, line))


def _ascii_mode() -> bool:
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    return os.environ.get("TERM", "").lower() == "dumb" or codecs.lookup(encoding).name != "utf-8"


def _ascii(line: str) -> str:
    return line.encode("ascii", "backslashreplace").decode("ascii")


def _clip(line: str, limit: int, ascii_only: bool) -> str:
    if ascii_only:
        line = _ascii(line)
    if _width(line) <= limit:
        return line
    if limit <= 0:
        return ""
    suffix = "." * min(limit, 3) if ascii_only else "…"
    remaining = limit - len(suffix)
    for index, char in enumerate(line):
        remaining -= _columns(char)
        if remaining < 0:
            return line[:index] + suffix
    return line


def _data(item: dict[str, Any]) -> dict[str, Any]:
    return item.get("data") or {}


def _status(node: dict[str, Any]) -> str:
    return _text(node.get("status") or "unknown")


def _symbol(status: str) -> str:
    return _SYMBOLS.get(status.casefold(), "?")


def _label(node: dict[str, Any]) -> str:
    return _text(node.get("label") or node["id"])


def _formation(node: dict[str, Any]) -> str:
    data = _data(node)
    return _text(data.get("resolved_mode") or data.get("formation") or data.get("mode") or node["kind"])


def _fields(data: dict[str, Any], *keys: str) -> list[str]:
    return [f"{key}={_text(data[key])}" for key in keys if key in data and data[key] not in (None, "")]


@dataclass
class _Graph:
    """Index node ownership once; run and batch sections include descendants."""

    snapshot: dict[str, Any]
    nodes: dict[str, dict[str, Any]] = field(init=False)
    groups: dict[str | None, list[dict[str, Any]]] = field(init=False)
    edges: list[dict[str, Any]] = field(init=False)

    def __post_init__(self) -> None:
        self.nodes = {node["id"]: node for node in sorted(self.snapshot.get("nodes", ()), key=lambda n: n["id"])}
        self.groups = defaultdict(list)
        self.edges = sorted(self.snapshot.get("edges", ()), key=lambda e: (e["from"], e["to"], e["kind"], e["id"]))
        for node in self.nodes.values():
            group = next((n["id"] for n in self.ancestry(node) if n["kind"] in {"run", "batch"}), None)
            self.groups[group].append(node)

    def ancestry(self, node: dict[str, Any]):
        seen = set()
        while node and node["id"] not in seen:
            seen.add(node["id"])
            yield node
            node = self.nodes.get(node.get("owner"))


def _chains(edges: list[dict[str, Any]]):
    """Yield edge-disjoint paths, starting at upstream nodes before branches."""
    outgoing = defaultdict(list)
    targets = {edge["to"] for edge in edges}
    for edge in reversed(edges):
        outgoing[edge["from"]].append(edge)
    for source in sorted(outgoing, key=lambda node_id: (node_id in targets, node_id)):
        while outgoing[source]:
            chain = []
            current = source
            while outgoing.get(current):
                edge = outgoing[current].pop()
                chain.append(edge)
                current = edge["to"]
            yield chain


def _pack(parts: list[str], prefix: str, separator: str, limit: int, ascii_only: bool):
    """Put whole fields on one line when they fit, or on separate aligned rows."""
    line = ""
    for part in parts:
        candidate = line + separator + part if line else prefix + part
        if line and _width(_ascii(candidate) if ascii_only else candidate) > limit:
            yield line
            line = prefix + part
        else:
            line = candidate
    if line:
        yield line


def _graph_rows(snapshot: dict[str, Any], width: int, ascii_only: bool, selected_id: str | None = None):
    """Yield display rows and the node ID attached to each selectable row."""
    graph = _Graph(snapshot)
    compact = width < 76
    limit = max(0, width - 1)
    arrow = "-->" if ascii_only else "──▶"
    branch = "-" if ascii_only else "├─"
    dot = " / " if ascii_only else " · "
    scope = snapshot.get("scope") or {}
    runs = {node_id for node_id, node in graph.nodes.items() if node["kind"] == "run"}
    pipe = [e for e in graph.edges if e["kind"] == "continues" and e["from"] in runs and e["to"] in runs]
    wave_order: dict[str, int] = {}
    if len(runs) > 1 and pipe:
        chains = list(_chains(pipe))
        for chain in chains:
            for node_id in [chain[0]["from"], *(e["to"] for e in chain)]:
                wave_order.setdefault(node_id, len(wave_order) + 1)
        yield "Pipe", None

        def card(node_id: str) -> str:
            node = graph.nodes[node_id]
            status = _status(node)
            members = graph.groups[node_id]
            tasks = [member for member in members if member["kind"] == "task"]
            result = next((_status(m) for m in members if m["kind"] == "selection"), status)
            if tasks:
                done = sum(_status(task).lower() in _DONE for task in tasks)
                result = f"{done}/{len(tasks)} ({result})"
            return f"[W{wave_order[node_id]} {_symbol(status)} {_formation(node)}{dot}{result}]"

        for chain in chains:
            parts = [card(chain[0]["from"])]
            for edge in chain:
                provenance = _text(_data(edge).get("provenance") or "continues")
                basis = "sha" if provenance == "sha_handoff" else provenance
                parts.append(f"{arrow} {basis} {card(edge['to'])}")
            for line in _pack(parts, "  ", " ", limit, ascii_only):
                yield line, None
    elif scope.get("kind") == "repo" or not graph.nodes:
        yield f"{_text(scope.get('kind') or 'Graph')} {_text(scope.get('id', ''))}".strip(), None

    def info(parts: list[str], prefix: str = "    "):
        for line in _pack(parts, prefix, dot, limit, ascii_only):
            yield line, None

    def row(node: dict[str, Any], heading: str, indent: str = ""):
        mark = ">" if node["id"] == selected_id else " "
        status = _status(node)
        yield f"{mark}{indent}{_symbol(status)} {status} {heading}", node["id"]

    ordered_groups = sorted(graph.groups, key=lambda node_id: (wave_order.get(node_id, sys.maxsize), node_id or ""))
    for owner in ordered_groups:
        nodes = graph.groups[owner]
        root = graph.nodes.get(owner)
        mode = "" if root is None else ("batch" if root["kind"] == "batch" else _formation(root))
        if root is not None:
            wave = f"W{wave_order[owner]} " if owner in wave_order else ""
            yield from row(root, f"{wave}{mode}{dot}{_label(root)}", " ")
            yield from info(_fields(_data(root), "isolation"))
            if mode == "relay" and _status(root).lower() == "paused":
                checkpoint = _data(root).get("next_checkpoint_id")
                if checkpoint:
                    yield f"  PAUSED{dot}Resume with --from-next {_text(checkpoint)}", None

        members = [node for node in nodes if node is not root]
        ids = {node["id"] for node in members}
        edges = [e for e in graph.edges if e["from"] in ids and e["to"] in ids]
        incoming = defaultdict(list)
        for edge in edges:
            if edge["kind"] == "depends_on":
                incoming[edge["to"]].append(_label(graph.nodes[edge["from"]]))

        if mode == "decompose":
            layers = defaultdict(list)
            for task in members:
                if task["kind"] == "task":
                    layers[_data(task).get("layer", 0)].append(task)
            ordered = []
            placed = set()
            for layer, tasks in sorted(layers.items()):
                ordered.append((None, f"Layer {_text(layer)} (width {len(tasks)})"))
                for task in tasks:
                    ordered.append((task, ""))
                    placed.add(task["id"])
                    for child in members:
                        if child.get("owner") == task["id"]:
                            ordered.append((child, ""))
                            placed.add(child["id"])
            ordered.extend((node, "") for node in members if node["id"] not in placed)
        else:
            order = {"snapshot": 0, "task": 1, "attempt": 2, "verdict": 3, "selection": 4, "comparison": 5}
            ordered = [(node, "") for node in sorted(members, key=lambda n: (
                graph.nodes.get(n.get("owner"), n)["id"] if mode == "batch" else "",
                order.get(n["kind"], 3),
                {"driver": 0, "navigator": 1}.get(_text(_data(n).get("role", "")).lower(), 2),
                n["id"],
            ))]

        if mode in {"race", "audit"} and any(n["kind"] == "snapshot" for n in members):
            stages = ("Baseline", "Candidates", "Selection") if mode == "race" else (
                "Frozen subject", "Independent audit / Mainline", "Comparison",
            )
            yield "  " + f" {arrow} ".join(stages), None
        if mode == "relay":
            relay = [e for e in edges if e["kind"] in {"produces", "consumes"}
                     and {graph.nodes[e[k]]["kind"] for k in ("from", "to")} == {"attempt", "checkpoint"}]

            def baton(node_id: str) -> str:
                node = graph.nodes[node_id]
                if node["kind"] == "checkpoint":
                    sha = _text(_data(node).get("snapshot_sha") or "")
                    return f"[Next checkpoint{dot}{sha[:12]}]" if sha else "[Next checkpoint]"
                return f"[{_label(node)}]"

            ordered = []
            placed = set()
            for chain in _chains(relay):
                chain_ids = [chain[0]["from"], *(edge["to"] for edge in chain)]
                for line in _pack([baton(chain_ids[0]), *(f"{arrow} {baton(i)}" for i in chain_ids[1:])],
                                  "  ", " ", limit, ascii_only):
                    yield line, None
                for node_id in chain_ids:
                    if node_id not in placed:
                        ordered.append((graph.nodes[node_id], ""))
                        placed.add(node_id)
            ordered.extend((node, "") for node in members if node["id"] not in placed)

        for node, section in ordered:
            if node is None:
                yield f"  {section}", None
                continue
            data = _data(node)
            kind = node["kind"]
            title = kind
            role = _text(data.get("role") or "").lower()
            if mode == "pair" and role in {"driver", "navigator"}:
                title = role.title()
            elif mode == "relay" and kind == "checkpoint":
                title = "Next checkpoint"
            elif mode == "audit" and kind == "comparison":
                result = {"match_pass": "=", "match_fail": "=", "mismatch": "!="}.get(_status(node), _status(node))
                title = f"comparison {result}"
            elif mode == "audit" and kind == "verdict":
                title = _text(data.get("verdict_kind") or data.get("kind") or "verdict").replace("_", " ")
            label = _label(node)
            nested = node.get("owner") in ids
            indent = "   " if nested else " "
            yield from row(node, f"{branch} {title}{dot}{label}", indent)
            keys = {
                "task": ("runner", "terminal_id", "allowed_paths", "owned_paths", "blocked_by", "ready_exists"),
                "attempt": ("runner", "terminal_id", "ready_exists", "owned_paths", "allowed_paths",
                            "hypothesis", "verify_status", "decision", "score"),
                "snapshot": ("base_sha", "subject_sha"),
                "checkpoint": ("snapshot_sha", "verify_passed", "done"),
                "selection": ("decision", "winner_attempt_id", "reason"),
                "verdict": ("decision", "score", "subject_sha"),
                "comparison": ("subject_sha",),
            }.get(kind, ())
            fields = _fields(data, *keys)
            if incoming[node["id"]]:
                fields.append("depends_on: " + ", ".join(incoming[node["id"]]))
            yield from info(fields, "      " if nested and not compact else "    ")

        mentions = sorted((e for e in edges if e["kind"] == "mention"), key=lambda e: _data(e).get("seq", 0))
        for edge in mentions:
            data = _data(edge)
            ack = "acked" if data.get("acknowledged", data.get("acked", False)) else "unacked"
            names = [_text(_data(graph.nodes[edge[key]]).get("role") or _label(graph.nodes[edge[key]]))
                     for key in ("from", "to")]
            yield f"  mention #{_text(data.get('seq', '?'))} ({ack}){dot}{names[0]} {arrow} {names[1]}", None


def render_graph_unicode(
    snapshot: dict[str, Any], *, width: int = 100, ascii_only: bool = False, selected_id: str | None = None,
) -> str:
    """Render a clean Unicode or ASCII static view with no ANSI codes."""
    return "\n".join(_clip(line, width - 1, ascii_only)
                     for line, _ in _graph_rows(snapshot, width, ascii_only, selected_id))


def _mermaid_text(value: Any) -> str:
    # Mermaid's decimal entity syntax escapes label delimiters and markup.
    return "".join(ch if ch.isalnum() or ch in " ._/-" else f"#{ord(ch)};" for ch in _text(value))


def render_graph_mermaid(snapshot: dict[str, Any]) -> str:
    """Render copyable Mermaid source with no user-controlled syntax."""
    graph = _Graph(snapshot)
    ids = {node_id: f"n{i}" for i, node_id in enumerate(graph.nodes)}
    grouped = sum(n["kind"] == "run" for n in graph.nodes.values()) > 1
    lines = ["flowchart LR"]
    for i, (owner, nodes) in enumerate(sorted(graph.groups.items(), key=lambda item: item[0] or "")):
        group = grouped and owner is not None
        indent = "    " if group else "  "
        if group:
            title = _mermaid_text(_label(graph.nodes[owner]))
            lines.append(f'  subgraph g{i}["{title}"]')
        for node in nodes:
            status = _status(node)
            label = _mermaid_text(f"{_symbol(status)} {status} {_label(node)}")
            lines.append(f'{indent}{ids[node["id"]]}["{label}"]')
        if group:
            lines.append("  end")
    for edge in graph.edges:
        if edge["from"] not in ids or edge["to"] not in ids:
            continue
        kind = edge["kind"]
        if kind == "depends_on":
            connector = "-->"
        elif kind == "continues":
            connector = f'==>|{_mermaid_text(_data(edge).get("provenance") or kind)}|'
        else:
            connector = f"-.->|{_mermaid_text(kind)}|"
        lines.append(f'{"  "}{ids[edge["from"]]} {connector} {ids[edge["to"]]}')
    return "\n".join(lines)


def render_graph_snapshot(snapshot: dict[str, Any], *, fmt: str = "unicode", width: int = 100) -> str:
    """Dispatch among terminal, Mermaid and lossless JSON formats."""
    if fmt in ("unicode", "ascii"):
        return render_graph_unicode(snapshot, width=width, ascii_only=fmt == "ascii" or _ascii_mode())
    if fmt == "mermaid":
        return render_graph_mermaid(snapshot)
    if fmt == "json":
        return json.dumps(snapshot, indent=2, sort_keys=True)
    raise ValueError(f"Unsupported graph format: {fmt!r}")


@dataclass
class WatchState:
    """Watch selection, input parsing and user actions, independent of terminal IO."""

    snapshot: dict[str, Any] = field(default_factory=dict, init=False)
    node_ids: list[str] = field(default_factory=list, init=False)
    selected_id: str | None = field(default=None, init=False)
    view: str = field(default="graph", init=False)
    stale: str = field(default="", init=False)
    feedback: str = field(default="", init=False)
    preview: str = field(default="", init=False)
    refresh_requested: bool = field(default=True, init=False)
    quit_requested: bool = field(default=False, init=False)
    offset: int = field(default=0, init=False)
    _pending: bytes = field(default=b"", init=False, repr=False)
    _escape_deadline: float = field(default=0.0, init=False, repr=False)

    def update_snapshot(self, snapshot: dict[str, Any]) -> None:
        if snapshot.get("unchanged"):
            if "live" in snapshot:
                self.snapshot = {**self.snapshot, "live": snapshot["live"]}
        else:
            self.snapshot = snapshot
            self.node_ids = [node_id for _, node_id in _graph_rows(snapshot, 100, False) if node_id is not None]
            if self.selected_id not in self.node_ids:
                self.selected_id = next(iter(self.node_ids), None)
        live = self.snapshot.get("live") or {}
        self.stale = "Live terminal status unavailable" if live.get("status") == "unavailable" else ""

    def disconnect(self, error: Exception) -> None:
        self.stale = _text(error) or type(error).__name__

    def _terminal(self) -> str | None:
        graph = _Graph(self.snapshot)
        node = graph.nodes.get(self.selected_id)
        if not node:
            return None
        live = (self.snapshot.get("live") or {}).get("terminals") or {}

        def address(candidate: dict[str, Any]) -> str | None:
            return _data(candidate).get("terminal_id") or (live.get(candidate["id"]) or {}).get("address")

        terminal = address(node)
        if terminal or node["kind"] != "task":
            return terminal
        attempts = [n for n in graph.nodes.values() if n.get("owner") == node["id"] and n["kind"] == "attempt"]
        active = _data(node).get("active_attempt_id")
        if active:
            return next((address(n) for n in attempts if active in (n["id"], _data(n).get("attempt_id"))), None)
        return address(attempts[0]) if len(attempts) == 1 else None

    def handle_key(
        self, key: str, *, focus_callback: Callable[[str], tuple[bool, str]] | None = None,
        peek_callback: Callable[[str], str] | None = None,
    ) -> None:
        """Consume one decoded key. Callbacks are used only for focus and peek."""
        if key in ("q", "\x03"):
            self.quit_requested = True
        elif key in ("up", "down", "j", "k") and self.node_ids:
            index = self.node_ids.index(self.selected_id)
            delta = -1 if key in ("up", "k") else 1
            new_id = self.node_ids[max(0, min(len(self.node_ids) - 1, index + delta))]
            if new_id != self.selected_id:
                self.selected_id = new_id
                self.offset = 0
                if self.view == "peek":
                    self.view = "graph"
        elif key in ("v", "m", "escape"):
            target = {"v": "evidence", "m": "mermaid", "escape": "graph"}[key]
            self.view = "graph" if self.view == target else target
            self.offset = 0
        elif key in ("[", "]") and self.view != "graph":
            self.offset = max(0, self.offset + (1 if key == "]" else -1))
        elif key == "r":
            self.refresh_requested = True
        elif key in ("p", "\r", "\n", "f"):
            terminal = self._terminal()
            if key == "f":
                if terminal and focus_callback:
                    try:
                        ok, message = focus_callback(terminal)
                        self.feedback = f"{'Focused' if ok else 'Focus failed'}: {_text(message) if message else _text(terminal)}"
                    except Exception as error:
                        self.feedback = f"Focus failed: {_text(error)}"
                else:
                    self.feedback = "Focus unavailable for this node"
            else:
                self.view = "peek"
                self.offset = 0
                self.preview = ""
                if terminal and peek_callback:
                    try:
                        self.preview = _clean(peek_callback(terminal), multiline=True) or "(empty terminal)"
                    except Exception as error:
                        self.preview = f"Preview unavailable: {_text(error)}"

    def feed_input(
        self, data: bytes, *, now: float,
        focus_callback: Callable[[str], tuple[bool, str]] | None = None,
        peek_callback: Callable[[str], str] | None = None,
    ) -> None:
        """Parse split ANSI arrow keys, deferring a bare Escape briefly."""
        self._pending += data
        if data and self._pending.startswith(b"\x1b"):
            self._escape_deadline = now + 0.12
        while self._pending and not self.quit_requested:
            pending = self._pending
            if pending.startswith((b"\x1b[", b"\x1bO")):
                end = next((i for i in range(2, len(pending)) if 0x40 <= pending[i] <= 0x7e), None)
                if end is None:
                    if now >= self._escape_deadline:
                        self._pending = b""
                    break
                key = {ord("A"): "up", ord("B"): "down"}.get(pending[end], "")
                self._pending = pending[end + 1:]
            elif pending.startswith(b"\x1b"):
                if len(pending) == 1 and data:
                    self._escape_deadline = now + 0.12
                if len(pending) == 1 and now < self._escape_deadline:
                    break
                key = "escape"
                self._pending = pending[1:]
            else:
                key = chr(pending[0])
                self._pending = pending[1:]
            self.handle_key(key, focus_callback=focus_callback, peek_callback=peek_callback)


def _evidence(state: WatchState) -> list[str]:
    graph = _Graph(state.snapshot)
    node = graph.nodes.get(state.selected_id)
    if node is None:
        return ["No node selected"]
    ancestors = list(graph.ancestry(node))
    inherited = {key: value for ancestor in reversed(ancestors) for key, value in _data(ancestor).items()}
    lines = [f"{_symbol(_status(node))} {_status(node)} {_label(node)}", f"id={_text(node['id'])}"]
    lines.extend(_fields(inherited, *_EVIDENCE))
    events = inherited.get("recent_events") or []
    if events:
        lines.append("Recent events (recent_events)")
        for event in events:
            if isinstance(event, dict):
                lines.append("  " + "  ".join(f"{_text(key)}={_text(value)}" for key, value in event.items()))
            else:
                lines.append("  " + _text(event))
    return lines


def build_watch_frame(
    state: WatchState, *, width: int = 100, height: int = 24, ascii_only: bool = False,
) -> list[str]:
    """Return a plain-text viewport; the terminal adapter adds cursor control."""
    if height <= 0:
        return []
    mode = {"graph": "Graph", "evidence": "Evidence", "peek": "Preview", "mermaid": "Mermaid"}[state.view]
    title = f"STALE | {mode}: {state.stale}" if state.stale else f"hflow watch | {mode}"
    if state.view == "graph":
        rows = list(_graph_rows(state.snapshot, width, ascii_only, state.selected_id))
        body = [line for line, _ in rows]
        anchor = next((i for i, (_, node_id) in enumerate(rows) if node_id and node_id == state.selected_id), 0)
    else:
        anchor = state.offset
        if state.view == "mermaid":
            body = render_graph_mermaid(state.snapshot).split("\n")
        elif state.view == "peek" and state.preview:
            body = state.preview.split("\n")
        else:
            body = _evidence(state)
    controls = "j/k move  p peek  f focus  v evidence  m Mermaid  r refresh  q quit"
    if state.view != "graph":
        controls = "[/] scroll  Esc back  q quit  r refresh"
    elif width < 76:
        controls = "j/k move p peek f focus v info m code r sync q quit"
    foot = [state.feedback, controls] if state.feedback and height >= 3 else [controls]
    available = max(0, height - 1 - len(foot))
    start = min(max(0, len(body) - max(1, available)), max(0, anchor - (available // 2 if state.view == "graph" else 0)))
    visible = body[start:start + available]
    lines = [title, *visible, *([""] * (available - len(visible))), *foot] if height > 1 else [title]
    return [_clip(line, width - 1, ascii_only) for line in lines]


class _WatchStopped(BaseException):
    pass


def _draw_frame(frame: list[str], previous: list[str]) -> None:
    changes = []
    for i in range(max(len(frame), len(previous))):
        line = frame[i] if i < len(frame) else ""
        if i >= len(previous) or line != previous[i]:
            changes.append(f"\x1b[{i + 1};1H\x1b[2K{line}")
    if changes:
        sys.stdout.write("".join(changes))
        sys.stdout.flush()


def run_watch_tui(
    fetch_snapshot: Callable[[str | None], dict[str, Any]],
    *,
    run_id: str | None = None,
    batch_id: str | None = None,
    poll_interval: float = 0.75,
    focus_callback: Callable[[str], tuple[bool, str]] | None = None,
    peek_callback: Callable[[str], str] | None = None,
) -> int:
    """Observe snapshots in an alternate screen, with a one-frame pipe fallback."""
    scope_id = run_id if run_id is not None else batch_id
    state = WatchState()

    def refresh() -> None:
        state.refresh_requested = False
        try:
            state.update_snapshot(fetch_snapshot(scope_id))
        except Exception as error:
            state.disconnect(error)

    if not (sys.stdin.isatty() and sys.stdout.isatty()) or os.environ.get("TERM", "").lower() == "dumb" or os.name != "posix":
        print("hflow watch needs an interactive terminal; use hflow graph for static output.", file=sys.stderr)
        refresh()
        if state.stale:
            print(f"STALE: {_ascii(state.stale) if _ascii_mode() else state.stale}", file=sys.stderr)
        print(render_graph_snapshot(state.snapshot))
        return 0

    import termios
    import tty

    fd = sys.stdin.fileno()
    out_fd = sys.stdout.fileno()
    saved = termios.tcgetattr(fd)
    previous_handlers: dict[int, Any] = {}
    resized = False
    closing = False
    active = False
    ascii_only = _ascii_mode()

    def on_resize(_signum, _frame):
        nonlocal resized
        resized = True

    def on_stop(_signum, _frame):
        if not closing:
            raise _WatchStopped

    try:
        for signum, handler in ((signal.SIGWINCH, on_resize), (signal.SIGINT, on_stop), (signal.SIGTERM, on_stop)):
            previous_handlers[signum] = signal.getsignal(signum)
            signal.signal(signum, handler)
        tty.setraw(fd, termios.TCSANOW)
        active = True
        sys.stdout.write("\x1b[?1049h\x1b[?25l\x1b[2J")
        sys.stdout.flush()
        previous: list[str] = []
        next_poll = 0.0
        interval = max(0.05, poll_interval)
        dirty = True
        with selectors.DefaultSelector() as selector:
            selector.register(fd, selectors.EVENT_READ)
            while not state.quit_requested:
                if state.refresh_requested or time.monotonic() >= next_poll:
                    refresh()
                    next_poll = time.monotonic() + interval
                    dirty = True
                if resized:
                    resized = False
                    sys.stdout.write("\x1b[2J")
                    previous = []
                    dirty = True
                if dirty:
                    size = os.get_terminal_size(out_fd)
                    frame = build_watch_frame(state, width=size.columns or 80, height=size.lines or 24, ascii_only=ascii_only)
                    _draw_frame(frame, previous)
                    previous = frame
                    dirty = False
                # Bound the wait so SIGWINCH and a bare Esc are handled even with a long poll interval.
                ready = selector.select(max(0, min(0.10, next_poll - time.monotonic())))
                if ready or state._pending:
                    data = os.read(fd, 4096) if ready else b""
                    if ready and not data:
                        break
                    state.feed_input(data, now=time.monotonic(), focus_callback=focus_callback, peek_callback=peek_callback)
                    dirty = True
    except (_WatchStopped, KeyboardInterrupt):
        pass
    finally:
        closing = True
        try:
            try:
                # Discard unread watch keystrokes; on macOS this also avoids PENDIN.
                termios.tcsetattr(fd, termios.TCSAFLUSH, saved)
            finally:
                if active:
                    sys.stdout.write("\x1b[?25h\x1b[?1049l")
                    sys.stdout.flush()
        finally:
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
    return 0


__all__ = [
    "render_graph_unicode",
    "render_graph_mermaid",
    "render_graph_snapshot",
    "run_watch_tui",
    "WatchState",
    "build_watch_frame",
]
