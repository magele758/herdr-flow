"""Topic metadata and the generated research index."""

from __future__ import annotations

from datetime import date as date_cls, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Any, Callable, Mapping, Sequence
import unicodedata
from urllib.parse import quote as url_quote
import uuid

if __package__:
    from . import research_io as _io
else:
    import research_io as _io


_FRONTMATTER_KEY_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_-]*)\s*:(.*)$")
_INT_RE = re.compile(r"^-?(?:0|[1-9][0-9]*)$")

_FRONTMATTER_KEY_ORDER: tuple[str, ...] = (
    "schema_version",
    "topic_id",
    "title",
    "date",
    "status",
    "tags",
    "run_ids",
    "base_sha",
    "formation",
    "documents",
    "superseded_by",
    "summary",
    "updated_at",
)


# ---------------------------------------------------------------------------
# Pure-stdlib restricted YAML 1.2 frontmatter parser & renderer
# ---------------------------------------------------------------------------


def _strip_inline_yaml_comment(raw: str) -> str:
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(raw):
        if escaped:
            escaped = False
            continue
        if in_double:
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
        elif in_single:
            if ch == "'":
                in_single = False
        else:
            if ch == '"':
                in_double = True
            elif ch == "'":
                in_single = True
            elif ch == "#" and (idx == 0 or raw[idx - 1].isspace()):
                return raw[:idx].rstrip()
    return raw.strip()


def _parse_yaml_scalar(raw: str) -> Any:
    cleaned = _strip_inline_yaml_comment(raw.strip())
    if not cleaned:
        return ""
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        try:
            return json.loads(cleaned)
        except ValueError:
            return cleaned[1:-1]
    if len(cleaned) >= 2 and cleaned[0] == "'" and cleaned[-1] == "'":
        return cleaned[1:-1].replace("''", "'")
    low = cleaned.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    if low in ("null", "~"):
        return None
    if _INT_RE.fullmatch(cleaned):
        try:
            return int(cleaned)
        except ValueError:
            return cleaned
    return cleaned


def _parse_inline_yaml_list(raw: str) -> list[Any]:
    cleaned = _strip_inline_yaml_comment(raw.strip())
    if not (cleaned.startswith("[") and cleaned.endswith("]")):
        return [_parse_yaml_scalar(cleaned)]
    try:
        loaded = json.loads(cleaned)
        if isinstance(loaded, list):
            return loaded
    except ValueError:
        pass
    inner = cleaned[1:-1].strip()
    if not inner:
        return []
    items: list[Any] = []
    buf: list[str] = []
    in_single = False
    in_double = False
    escaped = False
    for ch in inner:
        if escaped:
            buf.append(ch)
            escaped = False
            continue
        if in_double:
            buf.append(ch)
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
            continue
        if in_single:
            buf.append(ch)
            if ch == "'":
                in_single = False
            continue
        if ch == '"':
            in_double = True
            buf.append(ch)
        elif ch == "'":
            in_single = True
            buf.append(ch)
        elif ch == ",":
            token = "".join(buf).strip()
            if token:
                items.append(_parse_yaml_scalar(token))
            buf.clear()
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        items.append(_parse_yaml_scalar(tail))
    return items


def parse_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    """Parse restricted YAML 1.2 frontmatter from a Markdown document.

    Returns ``(metadata_dict, body_markdown)``. If no valid leading ``---`` block
    is present, returns ``({}, text)`` without raising.
    """
    if not isinstance(text, str) or not text:
        return {}, ""
    raw = text.lstrip("\ufeff")
    normalized = raw.replace("\r\n", "\n").replace("\r", "\n")
    lines = normalized.split("\n")
    if not lines or lines[0].strip() != "---":
        return {}, text

    closing_idx = -1
    for idx in range(1, len(lines)):
        stripped = lines[idx].strip()
        if stripped in ("---", "..."):
            closing_idx = idx
            break
    if closing_idx == -1:
        return {}, text

    fm_lines = lines[1:closing_idx]
    body = "\n".join(lines[closing_idx + 1 :])
    meta: dict[str, Any] = {}
    i = 0
    while i < len(fm_lines):
        line = fm_lines[i]
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            i += 1
            continue
        match = _FRONTMATTER_KEY_RE.match(line)
        if not match:
            i += 1
            continue
        key = match.group(1).strip()
        rest = match.group(2).strip()
        rest_no_comment = _strip_inline_yaml_comment(rest)
        if not rest_no_comment:
            items: list[Any] = []
            j = i + 1
            while j < len(fm_lines):
                sub = fm_lines[j]
                sub_stripped = sub.strip()
                if not sub_stripped or sub_stripped.startswith("#"):
                    j += 1
                    continue
                if sub_stripped == "-" or sub_stripped.startswith("- ") or sub_stripped.startswith("-\t"):
                    item_raw = sub_stripped[1:].strip()
                    items.append(_parse_yaml_scalar(item_raw))
                    j += 1
                    continue
                break
            meta[key] = items if items else ""
            i = j
            continue
        if rest_no_comment.startswith("[") and rest_no_comment.endswith("]"):
            meta[key] = _parse_inline_yaml_list(rest_no_comment)
        else:
            meta[key] = _parse_yaml_scalar(rest)
        i += 1

    # Do not strip a non-frontmatter `--- ... ---` block that had content but no valid key: value pairs.
    if not meta and any(l.strip() and not l.strip().startswith("#") for l in fm_lines):
        return {}, text
    return meta, body


def _format_yaml_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, (list, tuple)):
        return json.dumps(list(value), ensure_ascii=False)
    return json.dumps(str(value), ensure_ascii=False)


def render_frontmatter(meta: Mapping[str, Any]) -> str:
    """Render a mapping into canonical restricted YAML 1.2 frontmatter."""
    ordered_keys: list[str] = []
    seen: set[str] = set()
    for key in _FRONTMATTER_KEY_ORDER:
        if key in meta and meta[key] is not None:
            ordered_keys.append(key)
            seen.add(key)
    for key in sorted(meta.keys()):
        if key not in seen and meta[key] is not None:
            ordered_keys.append(key)
    lines = ["---"]
    for key in ordered_keys:
        lines.append(f"{key}: {_format_yaml_value(meta[key])}")
    lines.append("---")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Slug, topic discovery, CRUD, and deterministic INDEX.md sync
# ---------------------------------------------------------------------------


def normalize_slug(raw: str, *, allow_hash_fallback: bool = False) -> str:
    """Normalize ``raw`` into ASCII kebab-case matching ``^[a-z0-9][a-z0-9-]{1,79}$``."""
    text = str(raw or "").strip()
    decomposed = unicodedata.normalize("NFKD", text)
    ascii_only = decomposed.encode("ascii", "ignore").decode("ascii").lower()
    slug = re.sub(r"[^a-z0-9]+", "-", ascii_only).strip("-")
    if len(slug) > 80:
        slug = slug[:80].rstrip("-")
    if len(slug) < 2 or not _io._SLUG_RE.fullmatch(slug):
        if allow_hash_fallback and text:
            digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:8]
            return f"topic-{digest}"
        raise _io.ResearchError(
            f"Slug must yield 2..80 ASCII alphanumeric/hyphen characters (got {raw!r}); "
            "pass an explicit ASCII --slug."
        )
    return slug


def _validate_iso_date(raw: str) -> str:
    text = str(raw or "").strip()
    if not text:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        raise _io.ResearchError(f"Invalid ISO date (expected YYYY-MM-DD): {raw!r}")
    try:
        date_cls.fromisoformat(text)
    except ValueError as exc:
        raise _io.ResearchError(f"Invalid calendar date: {raw!r}") from exc
    return text


def _dedup_str_list(raw: Any, *, lowercase: bool = False, sort_items: bool = False) -> list[str]:
    if isinstance(raw, str):
        items = [part.strip() for part in raw.split(",") if part.strip()]
    elif isinstance(raw, (list, tuple)):
        items = [str(item).strip() for item in raw if str(item).strip()]
    else:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        val = item.lower() if lowercase else item
        if val and val not in seen:
            seen.add(val)
            out.append(val)
    if sort_items:
        out.sort()
    return out


def _scalar_str(val: Any) -> str:
    if isinstance(val, str):
        return val.strip()
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return str(val).strip()
    return ""


def _clean_single_line(text: str, *, max_len: int = 0) -> str:
    cleaned = re.sub(r"[\x00-\x1f\x7f]+", " ", str(text or ""))
    collapsed = " ".join(cleaned.split()).strip()
    if max_len > 0 and len(collapsed) > max_len:
        return collapsed[: max_len - 1].rstrip() + "…"
    return collapsed


def _extract_markdown_heading_and_excerpt(body: str) -> tuple[str, str]:
    title = ""
    excerpt = ""
    in_code = False
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if line.startswith("```"):
            in_code = not in_code
            continue
        if in_code or not line or line.startswith("<!--"):
            continue
        if line.startswith("# ") and not title:
            title = _clean_single_line(line[2:], max_len=160)
            continue
        if not line.startswith("#") and not line.startswith("|") and not line.startswith(">") and not excerpt:
            excerpt = _clean_single_line(line, max_len=240)
            if title:
                break
    return title, excerpt


def is_root_index_rel(rel: str, research_dir: str) -> bool:
    """Return True only for the top-level ``<research_dir>/INDEX.md`` path (case-insensitively), never nested files."""
    norm_rel = str(rel or "").strip("/")
    norm_root = str(research_dir or "").strip("/")
    if not norm_root:
        return norm_rel.casefold() == _io.INDEX_FILENAME.casefold()
    return norm_rel.casefold() == f"{norm_root}/{_io.INDEX_FILENAME}".casefold()


_DEFAULT_INDEX_HEADER = (
    "# Project Research Index\n\n"
    "<!-- Add custom project research conventions above or below the generated block. -->"
)


def _normalize_outer_region(region: str) -> str:
    """Strip only leading/trailing blank lines in O(N) while preserving Markdown-significant indentation."""
    lines = region.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    lo = 0
    hi = len(lines)
    while lo < hi and not lines[lo].strip():
        lo += 1
    while hi > lo and not lines[hi - 1].strip():
        hi -= 1
    return "\n".join(lines[lo:hi])


def _extract_index_custom_outer(text: str) -> tuple[str, str] | None:
    """Return ``(before, after)`` handwritten regions outside sentinels, or ``None`` if purely boilerplate."""
    try:
        span = _validate_index_sentinels(text)
    except _io.ResearchError:
        span = None
    if span is None:
        norm = _normalize_outer_region(text)
        return (norm, "") if norm else None
    start_idx, end_idx = span
    before = _normalize_outer_region(text[:start_idx])
    after = _normalize_outer_region(text[end_idx + len(_io.INDEX_END_MARKER) :])
    if before in ("", _DEFAULT_INDEX_HEADER) and not after:
        return None
    return (before, after)


def root_index_has_custom_content(
    worktree_root: str | Path,
    rel: str,
    research_dir: str,
    *,
    base_sha: str = "",
) -> bool:
    """Return True if a root ``<research_dir>/INDEX.md`` in ``worktree_root`` has unique handwritten notes."""
    if not is_root_index_rel(rel, research_dir):
        return False
    wt = Path(worktree_root).expanduser().resolve()
    parts = tuple(p for p in str(rel or "").strip("/").split("/") if p)
    if not parts:
        return False
    try:
        raw = _io._facade_hook("read_regular_contained", _io.read_regular_contained)(
            wt,
            parts,
            max_bytes=_io._facade_hook("MAX_RESEARCH_FILE_BYTES", _io.MAX_RESEARCH_FILE_BYTES),
            allow_literal_backslash=True,
        )
    except FileNotFoundError:
        return False
    except (_io.ResearchPathError, OSError):
        return True
    wt_outer = _extract_index_custom_outer(raw.decode("utf-8", errors="surrogateescape"))
    if wt_outer is None:
        return False
    eff_base = str(base_sha or "").strip()
    if eff_base:
        base_proc = _io._facade_hook("_run_git", _io._run_git)(wt, "show", f"{eff_base}:{rel}")
        if base_proc.returncode == 0:
            base_outer = _extract_index_custom_outer(base_proc.stdout)
            if base_outer == wt_outer:
                return False
    return True


def is_skippable_generated_root_index(
    worktree_root: str | Path,
    rel: str,
    research_dir: str,
    *,
    base_sha: str = "",
) -> bool:
    """Return True iff ``rel`` is the root ``INDEX.md`` and contains no unique handwritten user content."""
    return is_root_index_rel(rel, research_dir) and not root_index_has_custom_content(
        worktree_root, rel, research_dir, base_sha=base_sha,
    )


def _list_topic_documents_nofollow(
    workspace_root: Path,
    topic_rel_parts: tuple[str, ...],
    warnings: list[str],
    *,
    topic_rel_prefix: str = "",
    path_filter: Callable[[str], bool] | None = None,
) -> list[str]:
    docs = _io._facade_hook("_walk_contained_rel_files_nofollow", _io._walk_contained_rel_files_nofollow)(
        workspace_root.resolve(),
        topic_rel_parts,
        skip_hidden=True,
        exclude_top_names=frozenset({_io.SUMMARY_FILENAME}),
        warnings=warnings,
    )
    if path_filter is None:
        return docs
    prefix = topic_rel_prefix.rstrip("/")
    return [
        doc for doc in docs
        if path_filter(f"{prefix}/{doc}" if prefix else doc)
    ]


def _scan_topics(
    resolution: _io.ResearchRootResolution,
    *,
    include_body_excerpts: bool = True,
    path_filter: Callable[[str], bool] | None = None,
) -> tuple[list[_io.TopicRecord], list[str]]:
    """Scan all topic directories under ``resolution.research_root`` via ``dir_fd`` + ``O_NOFOLLOW``."""
    scan_warnings: list[str] = []
    research_parts = tuple(resolution.relative_dir.split("/"))
    try:
        rroot_fd = _io._open_dir_chain_nofollow(resolution.workspace_root, research_parts)
    except FileNotFoundError:
        return [], scan_warnings

    try:
        try:
            child_names = sorted(os.listdir(rroot_fd))
        except OSError as exc:
            raise _io.ResearchPathError(
                f"Cannot list research directory {resolution.relative_dir}: {exc}"
            ) from exc

        topic_dir_names: list[str] = []
        for name in child_names:
            if name.startswith(".") or name == _io.INDEX_FILENAME:
                continue
            try:
                st = os.lstat(name, dir_fd=rroot_fd)
            except OSError as exc:
                scan_warnings.append(f"Skipped unreadable entry {name}: {exc}")
                continue
            if stat.S_ISLNK(st.st_mode):
                scan_warnings.append(f"Skipped symlink entry under {resolution.relative_dir}: {name}")
                continue
            if stat.S_ISDIR(st.st_mode):
                topic_dir_names.append(name)
    finally:
        os.close(rroot_fd)

    topics: list[_io.TopicRecord] = []
    for name in topic_dir_names:
        topic_warnings: list[str] = []
        topic_rel_parts = (*research_parts, name)

        dir_date = ""
        dir_slug = name
        date_match = _io._DATE_PREFIX_RE.fullmatch(name)
        if date_match:
            try:
                date_cls.fromisoformat(date_match.group(1))
                dir_date = date_match.group(1)
                dir_slug = date_match.group(2)
            except ValueError:
                pass

        fm: dict[str, Any] = {}
        body = ""
        has_summary = False
        has_frontmatter = False
        topic_rel_prefix = f"{resolution.relative_dir}/{name}"
        summary_rel = f"{topic_rel_prefix}/{_io.SUMMARY_FILENAME}"
        if path_filter is None or path_filter(summary_rel):
            try:
                summary_bytes = _io._facade_hook("read_regular_contained", _io.read_regular_contained)(
                    resolution.workspace_root, (*topic_rel_parts, _io.SUMMARY_FILENAME),
                )
                has_summary = True
                summary_text = summary_bytes.decode("utf-8", errors="replace")
                fm, body = parse_frontmatter(summary_text)
                has_frontmatter = bool(fm)
            except FileNotFoundError:
                pass
            except _io.ResearchPathError as exc:
                topic_warnings.append(f"Skipped unsafe {_io.SUMMARY_FILENAME}: {exc}")

        discovered_docs = _list_topic_documents_nofollow(
            resolution.workspace_root,
            topic_rel_parts,
            topic_warnings,
            topic_rel_prefix=topic_rel_prefix,
            path_filter=path_filter,
        )
        if path_filter is not None and not has_summary and not discovered_docs:
            continue

        derived_title = ""
        derived_summary = ""
        if include_body_excerpts:
            derived_title, derived_summary = _extract_markdown_heading_and_excerpt(body) if body else ("", "")
            if not derived_title:
                first_md = next((d for d in discovered_docs if d.lower().endswith(".md")), "")
                if first_md:
                    try:
                        raw_md = _io._facade_hook("read_regular_contained", _io.read_regular_contained)(
                            resolution.workspace_root, (*topic_rel_parts, *first_md.split("/")),
                            max_bytes=256 * 1024,
                        ).decode("utf-8", errors="replace")
                        md_fm, md_body = parse_frontmatter(raw_md)
                        derived_title = _clean_single_line(_scalar_str(md_fm.get("title")), max_len=160)
                        if not derived_title:
                            derived_title, fallback_sum = _extract_markdown_heading_and_excerpt(md_body)
                            if not derived_summary:
                                derived_summary = fallback_sum
                    except (FileNotFoundError, _io.ResearchPathError):
                        pass
        if not derived_title:
            derived_title = dir_slug.replace("-", " ").replace("_", " ").title()

        fm_topic_id = _scalar_str(fm.get("topic_id"))
        if fm_topic_id and fm_topic_id != name:
            topic_warnings.append(
                f"Frontmatter topic_id {fm_topic_id!r} differs from directory name {name!r}"
            )

        raw_status = (_scalar_str(fm.get("status")) or "active").lower()
        if raw_status not in _io.VALID_TOPIC_STATUSES:
            topic_warnings.append(f"Unknown topic status {raw_status!r}; treating as 'active'")
            raw_status = "active"

        topic_date = _scalar_str(fm.get("date")) or dir_date
        title_str = _clean_single_line(_scalar_str(fm.get("title")) or derived_title, max_len=160)
        fm_summary = _scalar_str(fm.get("summary"))
        summary_str = _clean_single_line(fm_summary) if fm_summary else derived_summary
        tags = _dedup_str_list(fm.get("tags"), lowercase=True)
        run_ids = _dedup_str_list(fm.get("run_ids"))
        base_sha = _scalar_str(fm.get("base_sha"))
        formation = _scalar_str(fm.get("formation"))
        updated_at = _scalar_str(fm.get("updated_at"))

        topics.append(
            _io.TopicRecord(
                topic_id=name,
                slug=dir_slug,
                date=topic_date,
                title=title_str,
                status=raw_status,
                summary=summary_str,
                tags=tags,
                run_ids=run_ids,
                base_sha=base_sha,
                formation=formation,
                documents=discovered_docs,
                updated_at=updated_at,
                relative_path=f"{resolution.relative_dir}/{name}",
                has_summary=has_summary,
                has_frontmatter=has_frontmatter,
                warnings=topic_warnings,
            )
        )

    # Deterministic sort: (date DESC, topic_id ASC)
    topics.sort(key=lambda t: t.topic_id)
    topics.sort(key=lambda t: t.date, reverse=True)
    return topics, scan_warnings


def _find_topic(topics: Sequence[_io.TopicRecord], topic_ref: str) -> _io.TopicRecord:
    ref = str(topic_ref or "").strip()
    if not ref:
        raise _io.ResearchError("Topic reference must not be empty")
    exact_id = [t for t in topics if t.topic_id == ref]
    if len(exact_id) == 1:
        return exact_id[0]
    exact_slug = [t for t in topics if t.slug == ref]
    if len(exact_slug) == 1:
        return exact_slug[0]
    if len(exact_slug) > 1:
        ids = ", ".join(t.topic_id for t in exact_slug)
        raise _io.ResearchError(f"Ambiguous topic reference {ref!r}; matches: {ids}")
    try:
        norm = normalize_slug(ref)
    except _io.ResearchError:
        norm = ""
    if norm:
        norm_matches = [t for t in topics if t.slug == norm]
        if len(norm_matches) == 1:
            return norm_matches[0]
        if len(norm_matches) > 1:
            ids = ", ".join(t.topic_id for t in norm_matches)
            raise _io.ResearchError(f"Ambiguous topic reference {ref!r}; matches: {ids}")
    raise _io.ResearchNotFoundError(f"Research topic not found: {ref!r}")


def _escape_md_cell(text: str) -> str:
    cleaned = _clean_single_line(text)
    return cleaned.replace("|", "\\|").replace("<!--", "&lt;!--").replace("-->", "--&gt;")


def _escape_md_link_label(text: str) -> str:
    return _escape_md_cell(text).replace("[", "\\[").replace("]", "\\]")


def _render_index_row(topic: _io.TopicRecord) -> str:
    date_cell = _escape_md_cell(topic.date or "—")
    encoded_id = url_quote(topic.topic_id, safe="-_.~")
    link_target = (
        f"./{encoded_id}/{_io.SUMMARY_FILENAME}"
        if topic.has_summary
        else f"./{encoded_id}/"
    )
    raw_slug = topic.slug or topic.topic_id
    slug_label = _escape_md_link_label(raw_slug)
    title_clean = _escape_md_cell(topic.title)
    if title_clean and title_clean.lower() != _escape_md_cell(raw_slug).lower():
        topic_cell = f"[{slug_label}]({link_target}) — {title_clean}"
    else:
        topic_cell = f"[{slug_label}]({link_target})"
    status_cell = f"`{_escape_md_cell(topic.status)}`"
    summary_cell = _escape_md_cell(topic.summary) or "—"
    docs_cell = str(len(topic.documents))
    runs_cell = ", ".join(f"`{_escape_md_cell(rid)}`" for rid in topic.run_ids) if topic.run_ids else "—"
    return f"| {date_cell} | {topic_cell} | {status_cell} | {summary_cell} | {docs_cell} | {runs_cell} |"


def _render_index_block(topics: Sequence[_io.TopicRecord]) -> str:
    lines = [
        _io.INDEX_START_MARKER,
        f"<!-- generated_by: hflow research index | schema_version: 1 | topics: {len(topics)} -->",
        "",
        "| Date | Topic | Status | Summary | Docs | Runs |",
        "| --- | --- | --- | --- | ---: | --- |",
    ]
    if not topics:
        lines.append("| — | *(No research topics yet)* | — | — | 0 | — |")
    else:
        for topic in topics:
            lines.append(_render_index_row(topic))
    lines.extend(["", _io.INDEX_END_MARKER])
    return "\n".join(lines)


def _inline_code_span_ranges(text: str) -> list[tuple[int, int]]:
    """Return CommonMark inline backtick code-span ``[start, end)`` ranges within a paragraph."""
    ranges: list[tuple[int, int]] = []
    i = 0
    n = len(text)
    while i < n:
        if text[i] == "\\":
            bs_end = i
            while bs_end < n and text[bs_end] == "\\":
                bs_end += 1
            bs_count = bs_end - i
            if bs_count % 2 == 1 and bs_end < n and text[bs_end] == "`":
                # Odd number of backslashes before backtick escapes that single backtick.
                i = bs_end + 1
            else:
                # Even number of backslashes escape each other; following backtick stays active.
                i = bs_end
            continue
        if text[i] == "`":
            j = i
            while j < n and text[j] == "`":
                j += 1
            ticks = text[i:j]
            close = text.find(ticks, j)
            while close != -1:
                end_close = close + len(ticks)
                if (close == j or text[close - 1] != "`") and (end_close == n or text[end_close] != "`"):
                    break
                close = text.find(ticks, end_close)
            if close != -1:
                end_span = close + len(ticks)
                ranges.append((i, end_span))
                i = end_span
                continue
            i = j
        else:
            i += 1
    return ranges


def _is_indented_code_line(line: str) -> bool:
    """Return True when ``line`` starts with CommonMark indented code indentation (>= 4 spaces or a tab)."""
    cols = 0
    for ch in line:
        if ch == " ":
            cols += 1
            if cols >= 4:
                return True
        elif ch == "\t":
            return True
        else:
            return False
    return False


_THEMATIC_BREAK_RE = re.compile(r"^ {0,3}([-*_])(?:[ \t]*\1){2,}[ \t]*$")
_SETEXT_UNDERLINE_RE = re.compile(r"^ {0,3}(?:=+|-+)[ \t]*$")
_LIST_MARKER_RE = re.compile(r"^( {0,3})([-+*]|([0-9]{1,9})[.)])(?:([ \t]+)|$)")
_BQ_MARKER_RE = re.compile(r"^ {0,3}>")
# CommonMark §4.6 Rule 1: ANY of </pre>, </script>, </style>, </textarea> terminates Type 1.
_HTML_TYPE1_END_RE = re.compile(r"</(?:pre|script|style|textarea)>", re.IGNORECASE)
_HTML_TYPE1_OPEN_RE = re.compile(r"^ {0,3}<(?:pre|script|style|textarea)(?:[ \t>]|$)", re.IGNORECASE)
_HTML_TYPE2_END_RE = re.compile(r"-->")
_HTML_TYPE3_END_RE = re.compile(r"\?>")
_HTML_TYPE4_END_RE = re.compile(r">")
_HTML_TYPE5_END_RE = re.compile(r"]]>")
_HTML_TYPE6_OPEN_RE = re.compile(
    r"^ {0,3}</?(?:address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup"
    r"|dd|details|dialog|dir|div|dl|dt|fieldset|figcaption|figure|footer|form|frame|frameset"
    r"|h[1-6]|head|header|hr|html|iframe|legend|li|link|main|menu|menuitem|nav|noframes|ol"
    r"|optgroup|option|p|param|search|section|summary|table|tbody|td|tfoot|th|thead|title|tr"
    r"|track|ul)(?:[ \t>]|/>|$)",
    re.IGNORECASE,
)
# CommonMark 0.31.2 §4.6 Rule 7: complete open or closing HTML tag on a line by itself
# (cannot interrupt a paragraph; terminated by blank line or enclosing container exit).
# Per CommonMark §6.6, unquoted attribute values forbid only ASCII spaces/tabs/newlines and
# quotes/=/</>/`, so Unicode characters like NBSP (U+00A0) are valid inside unquoted values.
_HTML_TYPE7_OPEN_RE = re.compile(
    r"^(?: {0,3}<[A-Za-z][A-Za-z0-9-]*"
    r"(?:[ \t]+[A-Za-z_:][A-Za-z0-9_.:-]*"
    r"(?:[ \t]*=[ \t]*(?:[^ \t\r\n\"'=<>`]+|'[^']*'|\"[^\"]*\"))?)*"
    r"[ \t]*/?>[ \t]*|"
    r" {0,3}</[A-Za-z][A-Za-z0-9-]*[ \t]*>[ \t]*)$"
)
# CommonMark 0.31.2 §2.4: backslash escapes apply ONLY to ASCII punctuation characters.
_CM_ASCII_PUNCT = frozenset("!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~")


# CommonMark recognizes only CRLF, LF, or CR as line endings.
_MARKDOWN_LINES_RE = re.compile(r"[^\r\n]*(?:\r\n|\r|\n|$)")
_FENCE_OPEN_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
_HTML_COMMENT_OPEN_RE = re.compile(r"^ {0,3}<!--")
_HTML_DELIMITED_BLOCKS = (
    (re.compile(r"^ {0,3}<\?"), _HTML_TYPE3_END_RE),
    (re.compile(r"^ {0,3}<!\[CDATA\["), _HTML_TYPE5_END_RE),
    (re.compile(r"^ {0,3}<![A-Za-z]"), _HTML_TYPE4_END_RE),
)
_ATX_HEADING_RE = re.compile(r"^ {0,3}#{1,6}(?:[ \t]|$)")
_MALFORMED_SENTINELS = "Malformed research index sentinel markers in INDEX.md"


def _strip_leading_link_ref_defs(text: str) -> str:
    """Strip complete CommonMark 0.31.2 §4.7 link reference definitions from the start of ``text``."""
    pos = 0
    n = len(text)
    while pos < n:
        start = pos
        spaces = 0
        while pos < n and text[pos] == " " and spaces < 3:
            pos += 1
            spaces += 1
        if pos >= n or text[pos] != "[":
            return text[start:]
        pos += 1
        label_start = pos
        label_has_nonws = False
        label_ok = False
        while pos < n and (pos - label_start) <= 999:
            ch = text[pos]
            if ch == "\\" and pos + 1 < n and text[pos + 1] in _CM_ASCII_PUNCT:
                label_has_nonws = True
                pos += 2
                continue
            if ch == "[":
                break
            if ch == "]":
                label_ok = label_has_nonws
                pos += 1
                break
            if ch not in " \t\r\n\v\f":
                label_has_nonws = True
            pos += 1
        if not label_ok or pos >= n or text[pos] != ":":
            return text[start:]
        pos += 1

        # Optional spaces/tabs + at most one line ending + spaces/tabs before destination.
        while pos < n and text[pos] in " \t":
            pos += 1
        if pos < n and text[pos] in "\r\n":
            if text[pos] == "\r" and pos + 1 < n and text[pos + 1] == "\n":
                pos += 2
            else:
                pos += 1
            while pos < n and text[pos] in " \t":
                pos += 1
        if pos >= n:
            return text[start:]

        # Link destination: <...> or balanced-paren non-whitespace token.
        if text[pos] == "<":
            pos += 1
            dest_ok = False
            while pos < n:
                ch = text[pos]
                if ch == "\\" and pos + 1 < n and text[pos + 1] in _CM_ASCII_PUNCT:
                    pos += 2
                    continue
                if ch in "<\r\n":
                    break
                if ch == ">":
                    pos += 1
                    dest_ok = True
                    break
                pos += 1
            if not dest_ok:
                return text[start:]
        else:
            dest_start = pos
            paren_depth = 0
            while pos < n:
                ch = text[pos]
                if ch == "\\" and pos + 1 < n and text[pos + 1] in _CM_ASCII_PUNCT:
                    pos += 2
                    continue
                if ord(ch) <= 0x20 or ord(ch) == 0x7F:
                    break
                if ch == "(":
                    paren_depth += 1
                    if paren_depth > 32:
                        break
                elif ch == ")":
                    if paren_depth == 0:
                        break
                    paren_depth -= 1
                pos += 1
            if pos == dest_start or paren_depth != 0:
                return text[start:]

        after_dest = pos
        # Check if destination ends its line (only optional spaces/tabs before EOL/EOF).
        scan = after_dest
        while scan < n and text[scan] in " \t":
            scan += 1
        if scan >= n:
            dest_eol_ok = True
            after_dest_line = scan
        elif text[scan] in "\r\n":
            dest_eol_ok = True
            after_dest_line = scan + (2 if text[scan] == "\r" and scan + 1 < n and text[scan + 1] == "\n" else 1)
        else:
            dest_eol_ok = False
            after_dest_line = scan

        # Try optional link title preceded by whitespace (including at most one line ending).
        title_matched = False
        after_title_line = after_dest_line
        tpos = after_dest
        saw_ws = False
        while tpos < n and text[tpos] in " \t":
            tpos += 1
            saw_ws = True
        if tpos < n and text[tpos] in "\r\n":
            saw_ws = True
            tpos += 2 if (text[tpos] == "\r" and tpos + 1 < n and text[tpos + 1] == "\n") else 1
            while tpos < n and text[tpos] in " \t":
                tpos += 1
        if saw_ws and tpos < n and text[tpos] in "\"'(":
            opener = text[tpos]
            closer = ")" if opener == "(" else opener
            tpos += 1
            closed = False
            while tpos < n:
                ch = text[tpos]
                if ch == "\\" and tpos + 1 < n and text[tpos + 1] in _CM_ASCII_PUNCT:
                    tpos += 2
                    continue
                if opener == "(" and ch == "(":
                    break
                if ch == closer:
                    tpos += 1
                    closed = True
                    break
                if ch in "\r\n":
                    # Disallow blank lines inside a title.
                    nl = 2 if (ch == "\r" and tpos + 1 < n and text[tpos + 1] == "\n") else 1
                    nxt = tpos + nl
                    while nxt < n and text[nxt] in " \t":
                        nxt += 1
                    if nxt < n and text[nxt] in "\r\n":
                        break
                    tpos += nl
                    continue
                tpos += 1
            if closed:
                while tpos < n and text[tpos] in " \t":
                    tpos += 1
                if tpos >= n:
                    title_matched = True
                    after_title_line = tpos
                elif text[tpos] in "\r\n":
                    title_matched = True
                    after_title_line = tpos + (
                        2 if text[tpos] == "\r" and tpos + 1 < n and text[tpos + 1] == "\n" else 1
                    )

        if title_matched:
            pos = after_title_line
            continue
        if dest_eol_ok:
            pos = after_dest_line
            continue
        return text[start:]
    return ""

def _strip_cols(text: str, base_col: int, target_cols: int) -> tuple[bool, str, int]:
    """Consume exactly ``target_cols`` leading whitespace columns (expanding tabs to 4-col stops)."""
    col = base_col
    consumed = 0
    idx = 0
    n = len(text)
    while idx < n and consumed < target_cols:
        ch = text[idx]
        if ch == " ":
            col += 1
            consumed += 1
            idx += 1
        elif ch == "\t":
            step = 4 - (col % 4)
            if consumed + step > target_cols:
                leftover = (consumed + step) - target_cols
                return True, (" " * leftover) + text[idx + 1 :], base_col + target_cols
            col += step
            consumed += step
            idx += 1
        else:
            return False, text, base_col
    if consumed < target_cols:
        return False, text, base_col
    return True, text[idx:], base_col + target_cols

def _match_bq(text: str, base_col: int) -> tuple[bool, str, int]:
    m = _BQ_MARKER_RE.match(text)
    if not m:
        return False, text, base_col
    after = text[m.end() :]
    col = base_col + m.end()
    if after.startswith(" "):
        return True, after[1:], col + 1
    if after.startswith("\t"):
        step = 4 - (col % 4)
        return True, (" " * (step - 1)) + after[1:], col + 1
    return True, after, col

def _match_list_open(text: str, base_col: int, *, in_para: bool) -> tuple[bool, int, str, int]:
    if _THEMATIC_BREAK_RE.match(text):
        return False, 0, text, base_col
    m = _LIST_MARKER_RE.match(text)
    if not m:
        return False, 0, text, base_col
    lead = len(m.group(1))
    marker = m.group(2)
    digits = m.group(3)
    ws = m.group(4) or ""
    after_marker = text[m.end(2) :]
    is_empty_item = not after_marker.strip(" \t")
    if in_para:
        # CommonMark §5.2: only non-empty unordered items or ordered items starting at 1 interrupt paragraphs.
        if is_empty_item:
            return False, 0, text, base_col
        if digits is not None and int(digits) != 1:
            return False, 0, text, base_col
    marker_end_col = base_col + lead + len(marker)
    if is_empty_item:
        return True, lead + len(marker) + 1, "", marker_end_col + 1
    # Measure whitespace columns after the marker.
    ws_cols = 0
    c = marker_end_col
    for ch in ws:
        step = (4 - (c % 4)) if ch == "\t" else 1
        ws_cols += step
        c += step
    if ws_cols >= 5:
        # CommonMark indented-code-after-marker rule: only 1 column belongs to the marker.
        _, rest_after_one, new_col = _strip_cols(after_marker, marker_end_col, 1)
        return True, lead + len(marker) + 1, rest_after_one, new_col
    return True, lead + len(marker) + ws_cols, text[m.end() :], marker_end_col + ws_cols

def _match_containers(
    line: str,
    containers: list[tuple[str, int]],
) -> tuple[str, int, int]:
    """Return the remaining text, column, and matched container depth."""
    rest = line
    col = 0
    depth = 0
    for kind, required_indent in containers:
        if kind == "bq":
            matched, next_rest, next_col = _match_bq(rest, col)
        elif rest.strip(" \t"):
            matched, next_rest, next_col = _strip_cols(rest, col, required_indent)
        else:
            # An open list item can contain blank lines before its next indent check.
            matched, next_rest, next_col = True, "", col
        if not matched:
            break
        rest, col = next_rest, next_col
        depth += 1
    return rest, col, depth


def _collect_paragraph_markers(
    lines: list[tuple[int, str, str]],
    starts: list[int],
    ends: list[int],
) -> None:
    """Collect standalone sentinels and reject stray markers outside inline code."""
    if not lines:
        return
    paragraph_start = lines[0][0]
    paragraph = "".join(raw for _, raw, _ in lines)
    code_ranges = _inline_code_span_ranges(paragraph)
    for offset, _, line in lines:
        line_start = offset - paragraph_start
        line_end = line_start + len(line)
        non_code_parts: list[str] = []
        cursor = line_start
        any_code = False
        for code_start, code_end in code_ranges:
            if code_end <= line_start:
                continue
            if code_start >= line_end:
                break
            any_code = True
            if code_start > cursor:
                non_code_parts.append(paragraph[cursor:code_start])
            cursor = max(cursor, min(code_end, line_end))
        if cursor < line_end:
            non_code_parts.append(paragraph[cursor:line_end])
        outside_code = "".join(non_code_parts)
        stripped = line.strip(" \t\r\n")
        standalone = not any_code and not _is_indented_code_line(line)
        if standalone and stripped == _io.INDEX_START_MARKER:
            starts.append(offset + line.index(_io.INDEX_START_MARKER))
        elif standalone and stripped == _io.INDEX_END_MARKER:
            ends.append(offset + line.index(_io.INDEX_END_MARKER))
        elif _io.INDEX_START_MARKER in outside_code or _io.INDEX_END_MARKER in outside_code:
            raise _io.ResearchError(_MALFORMED_SENTINELS)


class _IndexSentinelScanner:
    """Track Markdown blocks and top-level inline spans while locating index markers."""

    def __init__(self) -> None:
        self.starts: list[int] = []
        self.ends: list[int] = []
        # Each container is a quote or a list item with its content column.
        self.containers: list[tuple[str, int]] = []
        self.active_block: tuple[str, Any, int] | None = None
        self.indented_code_depth: int | None = None
        self.paragraph_lines: list[tuple[int, str, str]] = []
        self.container_paragraph_lines: list[str] = []

    def _flush_paragraph(self) -> None:
        _collect_paragraph_markers(self.paragraph_lines, self.starts, self.ends)
        self.paragraph_lines.clear()

    def _end_paragraph(self) -> None:
        self._flush_paragraph()
        self.container_paragraph_lines.clear()

    def _has_active_paragraph(self) -> bool:
        if self.containers:
            paragraph = "".join(self.container_paragraph_lines)
        else:
            paragraph = "".join(raw for _, raw, _ in self.paragraph_lines)
        # CommonMark defines blank lines using only ASCII spaces/tabs/line endings.
        return bool(_strip_leading_link_ref_defs(paragraph).strip(" \t\r\n"))

    def _consume_active_block(
        self,
        rest: str,
        *,
        blank: bool,
        depth: int,
        can_close_container: bool,
    ) -> bool:
        if self.indented_code_depth is not None and depth < self.indented_code_depth and can_close_container:
            self.indented_code_depth = None
        if self.active_block is None:
            return False
        kind, closing, block_depth = self.active_block
        if (depth < block_depth and can_close_container) or (kind == "html_blank" and blank):
            self.active_block = None
            return False
        if kind == "fence":
            char, count = closing
            if re.match(rf"^ {{0,3}}{re.escape(char)}{{{count},}}[ \t]*$", rest):
                self.active_block = None
        elif kind == "html" and closing.search(rest):
            self.active_block = None
        return True

    def _open_containers(self, rest: str, col: int) -> str:
        opened = False
        while True:
            in_paragraph = self._has_active_paragraph()
            is_quote, next_rest, next_col = _match_bq(rest, col)
            if is_quote:
                container = ("bq", 0)
            else:
                is_item, indent, next_rest, next_col = _match_list_open(rest, col, in_para=in_paragraph)
                if not is_item:
                    return rest
                container = ("list", indent)
            if not opened:
                self._end_paragraph()
                opened = True
            self.containers.append(container)
            rest, col = next_rest, next_col
            if not rest.strip(" \t"):
                return rest

    def _open_delimited_html(self, rest: str, closing: re.Pattern[str]) -> None:
        self._end_paragraph()
        if not closing.search(rest):
            self.active_block = ("html", closing, len(self.containers))

    def _consume_html(self, rest: str, stripped: str, *, in_paragraph: bool) -> bool:
        # CommonMark §4.6 Types 1 and 2. Top-level marker comments are handled as
        # paragraph lines so the inline-code and standalone checks still apply.
        if _HTML_TYPE1_OPEN_RE.match(rest):
            self._open_delimited_html(rest, _HTML_TYPE1_END_RE)
            return True
        if _HTML_COMMENT_OPEN_RE.match(rest):
            if self.containers:
                self._open_delimited_html(rest, _HTML_TYPE2_END_RE)
                return True
            if stripped not in (_io.INDEX_START_MARKER, _io.INDEX_END_MARKER):
                if not _HTML_TYPE2_END_RE.search(rest):
                    self._flush_paragraph()
                    self.active_block = ("html", _HTML_TYPE2_END_RE, 0)
                    return True
                if _io.INDEX_START_MARKER not in rest and _io.INDEX_END_MARKER not in rest:
                    self._flush_paragraph()
                    return True
        # Types 3, 5, and 4, in that order so CDATA uses its specific delimiter.
        for opening, closing in _HTML_DELIMITED_BLOCKS:
            if opening.match(rest):
                self._open_delimited_html(rest, closing)
                return True
        # Types 6 and 7 terminate on blank lines or container exits.
        if _HTML_TYPE6_OPEN_RE.match(rest) or (not in_paragraph and _HTML_TYPE7_OPEN_RE.match(rest)):
            self._end_paragraph()
            self.active_block = ("html_blank", None, len(self.containers))
            return True
        return False

    def _consume_line(self, raw_line: str, offset: int) -> None:
        line = raw_line.rstrip("\r\n")
        rest, col, depth = _match_containers(line, self.containers)
        blank = not rest.strip(" \t\r\n")
        can_close_container = not blank or any(kind == "bq" for kind, _ in self.containers[depth:])
        if self._consume_active_block(rest, blank=blank, depth=depth, can_close_container=can_close_container):
            return
        if depth < len(self.containers) and can_close_container:
            self._end_paragraph()
            del self.containers[depth:]
        if self.indented_code_depth is not None:
            if blank or _is_indented_code_line(rest):
                return
            self.indented_code_depth = None
        # A Setext underline closes a paragraph only if text remains after link definitions.
        if blank or (self._has_active_paragraph() and _SETEXT_UNDERLINE_RE.match(rest)):
            self._end_paragraph()
            return

        rest = self._open_containers(rest, col)
        if not rest.strip(" \t\r\n"):
            return
        in_paragraph = self._has_active_paragraph()
        if not in_paragraph and _is_indented_code_line(rest):
            self._end_paragraph()
            self.indented_code_depth = len(self.containers)
            return
        opening = _FENCE_OPEN_RE.match(rest)
        if opening:
            marker = opening.group(1)
            if marker[0] != "`" or "`" not in rest[opening.end():]:
                self._end_paragraph()
                self.active_block = ("fence", (marker[0], len(marker)), len(self.containers))
                return
        if self._consume_html(rest, line.strip(" \t\r\n"), in_paragraph=in_paragraph):
            return
        if _ATX_HEADING_RE.match(rest) or _THEMATIC_BREAK_RE.match(rest):
            self._end_paragraph()
            if not self.containers:
                self.paragraph_lines.append((offset, raw_line, line))
                self._flush_paragraph()
            return
        if self.containers:
            self.container_paragraph_lines.append(rest + "\n")
        else:
            self.paragraph_lines.append((offset, raw_line, line))

    def scan(self, document: str) -> tuple[int, int] | None:
        for match in _MARKDOWN_LINES_RE.finditer(document):
            if match.group(0):
                self._consume_line(match.group(0), match.start())
        self._flush_paragraph()
        if self.active_block is not None and self.active_block[0] == "fence" and self.active_block[2] == 0:
            raise _io.ResearchError(_MALFORMED_SENTINELS)
        if not self.starts and not self.ends:
            return None
        if len(self.starts) != 1 or len(self.ends) != 1 or self.ends[0] < self.starts[0] + len(_io.INDEX_START_MARKER):
            raise _io.ResearchError(_MALFORMED_SENTINELS)
        return self.starts[0], self.ends[0]


def _validate_index_sentinels(existing: str) -> tuple[int, int] | None:
    """Locate the standalone sentinel pair, raising on malformed or ambiguous markers."""
    return _IndexSentinelScanner().scan(existing)


def _splice_index_document(existing: str | None, block: str, warnings: list[str]) -> str:
    if existing is None:
        return _DEFAULT_INDEX_HEADER + "\n\n" + block + "\n"
    span = _validate_index_sentinels(existing)
    if span is not None:
        start_idx, end_idx = span
        return existing[:start_idx] + block + existing[end_idx + len(_io.INDEX_END_MARKER) :]
    warnings.append(
        f"{_io.INDEX_FILENAME} lacked valid sentinel markers; appended generated block without clobbering existing content."
    )
    prefix = existing.rstrip("\n")
    if not prefix:
        return block + "\n"
    return prefix + "\n\n" + block + "\n"


def _resolve_existing_index_leaf(workspace_root: Path, research_parts: tuple[str, ...]) -> str:
    """Return existing on-disk root index filename casing (e.g. ``index.md`` on APFS) or ``INDEX.md``."""
    try:
        dir_fd = _io._open_dir_chain_nofollow(workspace_root, research_parts)
    except (FileNotFoundError, _io.ResearchPathError, OSError):
        return _io.INDEX_FILENAME
    try:
        entries = os.listdir(dir_fd)
    except OSError:
        return _io.INDEX_FILENAME
    finally:
        os.close(dir_fd)
    if _io.INDEX_FILENAME in entries:
        return _io.INDEX_FILENAME
    target_cf = _io.INDEX_FILENAME.casefold()
    for name in sorted(entries):
        if name.casefold() == target_cf:
            return name
    return _io.INDEX_FILENAME


def sync_index(
    repo_path: str | Path,
    *,
    check_only: bool = False,
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
    run_id: str = "",
    ledger: Any = None,
    path_filter: Callable[[str], bool] | None = None,
    emit_event: bool = True,
    snapshot_out: dict[str, Any] | None = None,
    index_filename: str | None = None,
) -> dict[str, Any]:
    """Deterministically rebuild or drift-check ``<research_dir>/INDEX.md``."""
    resolution = _io.resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    topics, base_warnings = _scan_topics(resolution, path_filter=path_filter)
    research_parts = tuple(resolution.relative_dir.split("/"))
    explicit_leaf: str | None = None
    if index_filename is not None and str(index_filename).strip():
        cand_leaf = str(index_filename).strip()
        if (
            "/" in cand_leaf
            or "\\" in cand_leaf
            or "\0" in cand_leaf
            or cand_leaf.casefold() != _io.INDEX_FILENAME.casefold()
        ):
            raise _io.ResearchPathError(f"Invalid index filename override: {index_filename!r}")
        explicit_leaf = cand_leaf
    index_leaf = explicit_leaf or _resolve_existing_index_leaf(resolution.workspace_root, research_parts)
    index_parts = (*research_parts, index_leaf)
    index_rel = f"{resolution.relative_dir}/{index_leaf}"
    block = _render_index_block(topics)

    def _read_existing_index() -> tuple[
        bool, bytes | None, tuple[int, int, int, int, int] | None, int | None, str | None,
    ]:
        try:
            open_regular = _io._facade_hook("open_regular_contained_nofollow", _io.open_regular_contained_nofollow)
            fd, info = open_regular(resolution.workspace_root, index_parts)
        except FileNotFoundError:
            return False, None, None, None, None
        try:
            if info.st_size > _io._facade_hook("MAX_RESEARCH_FILE_BYTES", _io.MAX_RESEARCH_FILE_BYTES):
                raise _io.ResearchPathError(f"Index file exceeds size cap: {index_rel}")
            before_st = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            prior_mode = stat.S_IMODE(info.st_mode)
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > _io._facade_hook("MAX_RESEARCH_FILE_BYTES", _io.MAX_RESEARCH_FILE_BYTES):
                    raise _io.ResearchPathError(f"Index file exceeded size cap while reading: {index_rel}")
                chunks.append(chunk)
            after_info = os.fstat(fd)
            after_st = (
                after_info.st_dev,
                after_info.st_ino,
                after_info.st_size,
                after_info.st_mtime_ns,
                after_info.st_ctime_ns,
            )
            if after_st != before_st:
                raise _io.ResearchConflictError(f"Index file changed concurrently while reading: {index_rel}")
            raw_bytes = b"".join(chunks)
            # Use surrogateescape so non-UTF-8 handwritten bytes outside sentinels round-trip verbatim.
            return True, raw_bytes, before_st, prior_mode, raw_bytes.decode("utf-8", errors="surrogateescape")
        finally:
            os.close(fd)

    if check_only or dry_run:
        warnings = list(base_warnings)
        _, prior_bytes, _, _, existing = _read_existing_index()
        rendered = _splice_index_document(existing, block, warnings)
        rendered_bytes = rendered.encode("utf-8", errors="surrogateescape")
        changed = prior_bytes != rendered_bytes
        if check_only:
            return {
                "ok": not changed,
                "action": "index",
                "check_only": True,
                "dry_run": False,
                "repo_root": str(resolution.workspace_root),
                "research_dir": resolution.relative_dir,
                "root_source": resolution.source,
                "index_path": index_rel,
                "topic_count": len(topics),
                "stale": changed,
                "changed": changed,
                "updated": False,
                "warnings": warnings,
            }
        return {
            "ok": True,
            "action": "index",
            "check_only": False,
            "dry_run": True,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "index_path": index_rel,
            "topic_count": len(topics),
            "stale": changed,
            "changed": changed,
            "would_write": changed,
            "updated": False,
            "warnings": warnings,
        }

    updated = False
    changed = False
    event_id = ""
    written_stat: tuple[int, int, int, int, int] | None = None
    written_sha256 = ""
    warnings = list(base_warnings)
    for attempt_no in range(3):
        warnings = list(base_warnings)
        index_leaf = explicit_leaf or _resolve_existing_index_leaf(resolution.workspace_root, research_parts)
        index_parts = (*research_parts, index_leaf)
        index_rel = f"{resolution.relative_dir}/{index_leaf}"
        try:
            had_before, prior_bytes, prior_stat, prior_mode, existing = _read_existing_index()
        except _io.ResearchConflictError:
            if attempt_no >= 2:
                raise
            continue
        rendered = _splice_index_document(existing, block, warnings)
        rendered_bytes = rendered.encode("utf-8", errors="surrogateescape")
        changed = prior_bytes != rendered_bytes
        if not changed:
            break
        try:
            atomic_write = _io._facade_hook("_atomic_write_contained_with_stat", _io._atomic_write_contained_with_stat)
            _, written_stat, written_sha256 = atomic_write(
                resolution.workspace_root,
                index_parts,
                rendered_bytes,
                exclusive=not had_before,
                expected_prior_stat=prior_stat if had_before else None,
                expected_prior_sha256=hashlib.sha256(prior_bytes).hexdigest() if (had_before and prior_bytes is not None) else None,
                preserve_mode=prior_mode if had_before else None,
                lock_home=_io._effective_home(home, os.environ if env is None else env),
            )
        except _io.ResearchConflictError:
            if attempt_no >= 2:
                raise
            continue
        updated = True
        if snapshot_out is not None:
            snapshot_out["had_before"] = had_before
            snapshot_out["prior_bytes"] = prior_bytes
            snapshot_out["prior_mode"] = prior_mode
            snapshot_out["written_stat"] = written_stat
            snapshot_out["written_sha256"] = written_sha256
            snapshot_out["index_name"] = index_leaf
        if emit_event:
            event_id = _io._emit_research_event(
                ledger,
                run_id,
                "research.indexed",
                {
                    "research_dir": resolution.relative_dir,
                    "index_path": index_rel,
                    "topic_count": len(topics),
                },
                home=home,
            )
        break

    return {
        "ok": True,
        "action": "index",
        "check_only": False,
        "dry_run": False,
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "index_path": index_rel,
        "topic_count": len(topics),
        "stale": False,
        "changed": changed,
        "updated": updated,
        "written_stat": written_stat,
        "written_sha256": written_sha256,
        "event_id": event_id,
        "warnings": warnings,
    }


def _rollback_index_if_unchanged(
    workspace_root: Path | str,
    research_dir: str,
    *,
    written_stat: tuple[int, int, int, int, int] | tuple[int, int, int, int] | None,
    written_sha256: str,
    had_before: bool,
    prior_bytes: bytes | None,
    index_name: str = _io.INDEX_FILENAME,
    prior_mode: int | None = None,
    lock_home: Path | None = None,
) -> bool:
    """Roll back a generated ``INDEX.md`` via ``O_NOFOLLOW`` ``dir_fd`` only if unchanged since write.

    Verifies all five stat fields ``(st_dev, st_ino, st_size, st_mtime_ns, st_ctime_ns)`` AND full
    SHA-256 digest (including a final re-read & stat/ctime check on both open fd and live pathname
    immediately before ``os.replace``/``os.unlink``) so neither a concurrent atomic replacement nor
    a concurrent in-place overwrite (even preserving size and mtime) nor a symlinked parent redirect
    can lose user data.
    """
    if written_stat is None or not written_sha256:
        return False
    if len(written_stat) == 5 and written_stat[4] < 0:
        return False
    leaf_name = str(index_name or _io.INDEX_FILENAME)
    if "/" in leaf_name or "\\" in leaf_name or leaf_name in ("", ".", "..") or "\0" in leaf_name:
        return False
    root_resolved = Path(workspace_root).expanduser().resolve()
    parent_parts = tuple(research_dir.strip("/").split("/"))
    try:
        dir_fd = _io._open_dir_chain_nofollow(root_resolved, parent_parts)
    except (FileNotFoundError, _io.ResearchPathError, OSError):
        return False
    try:
        target_lock = _io._facade_hook("_target_cas_lock", _io._target_cas_lock)
        with target_lock(dir_fd, leaf_name, root_resolved, eff_home=lock_home):
            try:
                cur_fd = os.open(leaf_name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
            except OSError:
                return False
            try:
                def _stat_key(st: os.stat_result) -> tuple[int, ...]:
                    if len(written_stat) == 5:
                        return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
                    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)

                def _matches_written() -> bool:
                    cur_st = os.fstat(cur_fd)
                    if not stat.S_ISREG(cur_st.st_mode):
                        return False
                    if _stat_key(cur_st) != written_stat:
                        return False
                    start_ctime = cur_st.st_ctime_ns
                    now_st = os.lstat(leaf_name, dir_fd=dir_fd)
                    if _stat_key(now_st) != written_stat or now_st.st_ctime_ns != start_ctime:
                        return False
                    os.lseek(cur_fd, 0, os.SEEK_SET)
                    digest = hashlib.sha256()
                    while True:
                        chunk = os.read(cur_fd, 65536)
                        if not chunk:
                            break
                        digest.update(chunk)
                    if digest.hexdigest() != written_sha256:
                        return False
                    after_fd_st = os.fstat(cur_fd)
                    if _stat_key(after_fd_st) != written_stat or after_fd_st.st_ctime_ns != start_ctime:
                        return False
                    after_name_st = os.lstat(leaf_name, dir_fd=dir_fd)
                    return _stat_key(after_name_st) == written_stat and after_name_st.st_ctime_ns == start_ctime

                if not _matches_written():
                    return False
                expected_written_mode = stat.S_IMODE(os.fstat(cur_fd).st_mode)

                if had_before and prior_bytes is not None:
                    restore_mode = stat.S_IMODE(prior_mode) if prior_mode is not None else expected_written_mode
                    rb_open_mode = 0o000 if os.sep == "/" else 0o600
                    prior_sha256 = hashlib.sha256(prior_bytes).hexdigest()
                    tmp_name: str | None = None
                    tmp_fd: int | None = None
                    rb_quad: tuple[int, int, int, int] = (0, 0, 0, 0)
                    try:
                        for _ in range(16):
                            cand = f".hflow-rollback-{os.getpid()}-{uuid.uuid4().hex[:12]}"
                            try:
                                tmp_fd = os.open(
                                    cand, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, rb_open_mode, dir_fd=dir_fd,
                                )
                                tmp_name = cand
                                break
                            except FileExistsError:
                                continue
                        if tmp_fd is None or tmp_name is None:
                            return False
                        try:
                            view = memoryview(prior_bytes)
                            written = 0
                            while written < len(view):
                                written += os.write(tmp_fd, view[written:])
                            os.fchmod(tmp_fd, restore_mode)
                            os.fsync(tmp_fd)
                            rb_st = os.fstat(tmp_fd)
                            rb_quad = (rb_st.st_dev, rb_st.st_ino, rb_st.st_size, rb_st.st_mtime_ns)
                        finally:
                            os.close(tmp_fd)
                            tmp_fd = None
                        # Fast pre-check before kernel swap.
                        if not _matches_written():
                            return False
                        # Atomically swap staged rollback with live leaf so any intervening save is
                        # parked safely in tmp_name instead of destroyed, verified by quad + mode + SHA-256,
                        # and restored atomically if it changed right up to the swap boundary.
                        try:
                            swapped = _io._facade_hook("_rename_swap_at", _io._rename_swap_at)(
                                dir_fd, tmp_name, leaf_name,
                            )
                        except FileNotFoundError:
                            return False
                        if not swapped:
                            return False
                        if _io._verify_fd_matches_quad_and_sha(
                            dir_fd,
                            tmp_name,
                            written_stat[:4],
                            written_sha256,
                            expected_mode=expected_written_mode,
                        ):
                            try:
                                os.unlink(tmp_name, dir_fd=dir_fd)
                            except OSError:
                                pass
                            tmp_name = None
                            return True
                        displaced_name = tmp_name
                        tmp_name = None
                        _io._restore_displaced_after_swap(
                            dir_fd,
                            displaced_name,
                            leaf_name,
                            staged_quad=rb_quad,
                            staged_sha256=prior_sha256,
                            staged_mode=restore_mode,
                        )
                        return False
                    finally:
                        if tmp_fd is not None:
                            os.close(tmp_fd)
                        if tmp_name is not None:
                            try:
                                os.unlink(tmp_name, dir_fd=dir_fd)
                            except OSError:
                                pass
                else:
                    if not _matches_written():
                        return False
                    # Atomically move leaf_name to a private trash name BEFORE unlinking so any
                    # intervening save is verified by quad + mode + SHA-256 and restored via exclusive
                    # rename instead of being deleted.
                    trash_name: str | None = None
                    for _ in range(16):
                        cand_trash = f".hflow-rollback-trash-{os.getpid()}-{uuid.uuid4().hex[:12]}"
                        try:
                            moved_excl = _io._facade_hook("_rename_exclusive_at", _io._rename_exclusive_at)(
                                dir_fd, leaf_name, cand_trash,
                            )
                        except FileExistsError:
                            continue
                        except FileNotFoundError:
                            return False
                        if moved_excl:
                            trash_name = cand_trash
                            break
                        try:
                            os.lstat(cand_trash, dir_fd=dir_fd)
                            continue
                        except FileNotFoundError:
                            pass
                        os.rename(leaf_name, cand_trash, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                        trash_name = cand_trash
                        break
                    if trash_name is None:
                        return False
                    if _io._verify_fd_matches_quad_and_sha(
                        dir_fd,
                        trash_name,
                        written_stat[:4],
                        written_sha256,
                        expected_mode=expected_written_mode,
                    ):
                        try:
                            os.unlink(trash_name, dir_fd=dir_fd)
                        except OSError:
                            pass
                        return True
                    # Intervening save was moved to trash_name: restore it atomically without clobbering
                    # any newer concurrent creation at leaf_name (unlink superseded trash_name on EEXIST).
                    try:
                        restored = _io._facade_hook("_rename_exclusive_at", _io._rename_exclusive_at)(
                            dir_fd, trash_name, leaf_name,
                        )
                        if not restored:
                            os.link(trash_name, leaf_name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                            os.unlink(trash_name, dir_fd=dir_fd)
                    except FileExistsError:
                        try:
                            os.unlink(trash_name, dir_fd=dir_fd)
                        except OSError:
                            pass
                    except OSError:
                        pass
                    return False
            except OSError:
                return False
            finally:
                os.close(cur_fd)
    except (_io.ResearchConflictError, _io.ResearchError):
        return False
    finally:
        os.close(dir_fd)


def list_topics(
    repo_path: str | Path,
    *,
    status: str = "",
    tag: str = "",
    run_id: str = "",
    since: str = "",
    limit: int | None = None,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """List research topics in the repository with optional filters (read-only)."""
    norm_status = str(status or "").strip().lower()
    if norm_status and norm_status not in _io.VALID_TOPIC_STATUSES:
        raise _io.ResearchError(
            f"Invalid status filter {status!r}; expected one of: {', '.join(_io.VALID_TOPIC_STATUSES)}"
        )
    norm_since = _validate_iso_date(since) if str(since or "").strip() else ""
    norm_tag = str(tag or "").strip().lower()
    norm_run = str(run_id or "").strip()

    resolution = _io.resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    topics, warnings = _scan_topics(resolution)
    filtered: list[_io.TopicRecord] = []
    for topic in topics:
        if norm_status and topic.status != norm_status:
            continue
        if norm_tag and norm_tag not in topic.tags:
            continue
        if norm_run and norm_run not in topic.run_ids:
            continue
        if norm_since and (not topic.date or topic.date < norm_since):
            continue
        filtered.append(topic)

    total = len(filtered)
    if limit is not None and limit >= 0:
        filtered = filtered[:limit]

    return {
        "ok": True,
        "action": "list",
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "total": total,
        "topics": [t.to_dict() for t in filtered],
        "warnings": warnings,
    }


def show_topic(
    repo_path: str | Path,
    topic_ref: str,
    *,
    full: bool = False,
    doc: str = "",
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Read a topic's metadata, ``SUMMARY.md``, document inventory, or a specific document."""
    resolution = _io.resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    topics, warnings = _scan_topics(resolution)
    topic = _find_topic(topics, topic_ref)
    research_parts = tuple(resolution.relative_dir.split("/"))
    topic_parts = (*research_parts, topic.topic_id)

    result: dict[str, Any] = {
        "ok": True,
        "action": "show",
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "topic": topic.to_dict(),
        "warnings": [*warnings, *topic.warnings],
    }

    if doc and doc.strip():
        doc_parts = _io._validate_topic_subpath(doc, allow_nested=True, forbid_summary=False)
        try:
            raw = _io._facade_hook("read_regular_contained", _io.read_regular_contained)(
                resolution.workspace_root, (*topic_parts, *doc_parts),
            )
        except FileNotFoundError as exc:
            raise _io.ResearchNotFoundError(
                f"Document {doc!r} not found in topic {topic.topic_id}"
            ) from exc
        doc_rel = "/".join(doc_parts)
        result["doc"] = doc_rel
        result["doc_path"] = f"{topic.relative_path}/{doc_rel}"
        result["doc_content"] = raw.decode("utf-8", errors="replace")
        return result

    summary_markdown = ""
    if topic.has_summary:
        try:
            summary_markdown = _io._facade_hook("read_regular_contained", _io.read_regular_contained)(
                resolution.workspace_root, (*topic_parts, _io.SUMMARY_FILENAME),
            ).decode("utf-8", errors="replace")
        except FileNotFoundError:
            summary_markdown = ""
    result["summary_markdown"] = summary_markdown

    if full:
        docs_content: dict[str, str] = {}
        for doc_rel in topic.documents:
            if not doc_rel.lower().endswith((".md", ".markdown", ".txt")):
                continue
            try:
                raw_doc = _io._facade_hook("read_regular_contained", _io.read_regular_contained)(
                    resolution.workspace_root, (*topic_parts, *doc_rel.split("/")),
                )
                docs_content[doc_rel] = raw_doc.decode("utf-8", errors="replace")
            except (FileNotFoundError, _io.ResearchPathError) as exc:
                result["warnings"].append(f"Skipped document {doc_rel}: {exc}")
        result["documents_content"] = docs_content

    return result
