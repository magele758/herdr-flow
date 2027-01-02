"""Research briefing context, worktree discovery, audit, and salvage."""

from __future__ import annotations

import ntpath
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any, Mapping, Sequence

if __package__:
    from . import research_index as _index, research_io as _io
    from .contracts import normalize_research_root_dir
    from .model_stack import DEFAULT_SLOT_RULES, canonical_slot
else:
    import research_index as _index
    import research_io as _io
    from hflow.contracts import normalize_research_root_dir
    from hflow.model_stack import DEFAULT_SLOT_RULES, canonical_slot


# ---------------------------------------------------------------------------
# Worker directives and briefing context
# ---------------------------------------------------------------------------

def _resolve_runner_cli(runner: str) -> str:
    raw = (runner or "").strip()
    if not raw:
        return ""
    base = raw.partition(":")[0].strip().lower()
    if base == "mock":
        return "mock"
    slot = canonical_slot(base)
    rule = DEFAULT_SLOT_RULES.get(slot)
    if rule is not None:
        return rule.cli
    if base.startswith("cursor") or base in ("opus", "sonnet", "glm", "glm-5.2"):
        return "cursor-agent"
    for prefix in ("agy", "codex", "claude", "grok", "omp"):
        if base == prefix or base.startswith(f"{prefix}-"):
            return prefix
    return base


def _is_qa_fix_role(role: str | None) -> bool:
    return str(role or "").strip().lower() in ("qa_fix", "qa-fix")


def _escape_glob_literal(path_str: str) -> str:
    """Escape glob metacharacters so a literal directory path is matched literally by _ScopePattern."""
    out: list[str] = []
    for ch in path_str:
        if ch in ("*", "?", "["):
            out.append(f"[{ch}]")
        else:
            out.append(ch)
    return "".join(out)


def _classify_research_write_scope(
    allowed_paths: Sequence[str],
    research_dir: str,
) -> tuple[str, list[str]]:
    """Classify worker write scope relative to ``research_dir``: ``'dir'``, ``'files'``, or ``'none'``.

    Uses exact NFA inclusion against the escaped literal ``research_dir`` so glob
    metacharacters in custom research roots and meaningful whitespace in scopes are
    never misinterpreted.
    """
    non_empty_raw = [str(raw or "") for raw in allowed_paths if str(raw or "")]
    if not non_empty_raw:
        return "dir", []

    entries: list[tuple[str, bool]] = []
    for text in non_empty_raw:
        if text.startswith("/") or "\\" in text or "\0" in text or ntpath.splitdrive(text)[0]:
            continue  # Invalid absolute/backslash scope pattern: fail closed instead of normalizing to relative.
        trailing_slash = text.endswith("/")
        raw_parts = [p for p in text.split("/") if p and p != "."]
        if any(p == ".." for p in raw_parts):
            continue
        if not raw_parts:
            return "dir", []  # "." or "./" covers the entire repo
        entries.append(("/".join(raw_parts), trailing_slash))
    if not entries:
        return "none", []

    target = research_dir.strip("/")
    escaped_target = _escape_glob_literal(target)
    try:
        if __package__:
            from . import memory as memory_mod
        else:
            from hflow import memory as memory_mod
    except Exception:
        memory_mod = None

    def _covers_full_research_root(pattern: str) -> bool:
        if memory_mod is not None:
            try:
                # Exact NFA inclusion: True iff EVERY path under literal target/** matches pattern.
                return not bool(memory_mod._scope_search([f"{escaped_target}/**"], [pattern], outside=True))
            except Exception:
                return False
        if pattern in ("*", "**"):
            return True
        target_has_glob = any(ch in target for ch in "*?[")
        if not target_has_glob and (pattern == target or pattern == f"{target}/**"):
            return True
        if target.startswith(f"{pattern}/") and not any(ch in pattern for ch in "*?["):
            return True
        return False

    def _overlaps_target(pattern: str) -> bool:
        if memory_mod is not None:
            try:
                return bool(memory_mod.paths_overlap([pattern], [escaped_target, f"{escaped_target}/**"]))
            except Exception:
                return False
        return (
            pattern in ("*", "**")
            or pattern == target
            or pattern.startswith(f"{target}/")
            or target.startswith(f"{pattern}/")
        )

    matched_scopes: list[str] = []
    for pattern, trailing_slash in entries:
        if not _overlaps_target(pattern):
            continue
        if _covers_full_research_root(pattern):
            return "dir", [pattern]
        display = f"{pattern}/" if trailing_slash else pattern
        if display not in matched_scopes:
            matched_scopes.append(display)

    if matched_scopes:
        return "files", matched_scopes
    return "none", []


def _allowed_paths_cover_research_dir(allowed_paths: Sequence[str], research_dir: str) -> bool:
    mode, _ = _classify_research_write_scope(allowed_paths, research_dir)
    return mode == "dir"


def build_worker_research_persistence_directive(
    *,
    research_dir: str = _io.DEFAULT_RESEARCH_DIR,
    runner: str = "",
    role: str = "worker",
    readonly: bool = False,
    allowed_paths: Sequence[str] = (),
    topic_dir: str = "",
    is_v1: bool = False,
) -> str:
    """Build mandatory role- and scope-aware research persistence instructions for workers.

    Returns ``""`` for ``mock`` runners so mock tests stay untouched.
    """
    if _resolve_runner_cli(runner) == "mock":
        return ""
    norm_dir = normalize_research_root_dir(research_dir) or _io.DEFAULT_RESEARCH_DIR

    if _is_qa_fix_role(role):
        return (
            f"{_io.WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 禁止将排查结论、报告或计划写入 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch` 或 `/tmp` 等私有/临时目录。\n"
            "- 本次为定点修复，仅修改缺陷相关文件，简短结论通过 `hflow note add` 或最终回复反馈主控。"
        )

    if readonly:
        return (
            f"{_io.WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 当前为只读角色，严格保持仓库文件只读不动（Keep all repository files unchanged）。\n"
            "- 禁止将最终调研/审计结论仅存放在 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch`、`.gemini/`、`.codex/` 或 `/tmp`（`$TMPDIR`）等私有临时目录。\n"
            "- 所有发现、证据与建议统一输出在结构化 verdict 的 `summary`/`defects`（或 `hflow note add`）中，由外层主控沉淀至项目内 "
            f"`{norm_dir}/`。"
        )

    scope_mode, matched_files = _classify_research_write_scope(allowed_paths, norm_dir)
    if scope_mode == "dir":
        safe_topic_dir = ""
        raw_td = str(topic_dir or "").strip()
        if raw_td and "`" not in raw_td and "\\" not in raw_td and "\0" not in raw_td and not any(ord(c) < 32 for c in raw_td):
            cleaned_td = raw_td.strip("/")
            prefix_td = f"{norm_dir}/"
            if cleaned_td.startswith(prefix_td):
                rest_td = cleaned_td[len(prefix_td) :]
                rest_segs = [s for s in rest_td.split("/") if s]
                if (
                    rest_segs
                    and all(
                        _io._SAFE_TOPIC_SLUG_HINT_RE.fullmatch(s)
                        and ".." not in s
                        and s.lower() not in _io.FORBIDDEN_RESEARCH_ROOTS
                        for s in rest_segs
                    )
                ):
                    safe_topic_dir = f"{norm_dir}/{'/'.join(rest_segs)}/"
        dest_hint = safe_topic_dir or f"{norm_dir}/<YYYY-MM-DD>-<slug>/"
        return (
            f"{_io.WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 严禁将最终研究报告、架构设计、RFC 或调研结论沉淀在 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch`、`.gemini/`、`.codex/`、`/tmp`（`$TMPDIR`）或仅留在 `$HFLOW_HOME/runs/<id>/artifacts`。\n"
            f"- 最终 Markdown 研究文档直接写入项目仓库内的 `{dest_hint}`，文中一律使用隐私干净的仓库相对路径（禁止个人家目录路径、内网地址或凭据）。\n"
            "- `hflow note add` 仅用于简短交接摘要（下游仅可见最近 2 条且截断至 280 字符），不要替代完整研究文档。"
        )

    if scope_mode == "files":
        def _format_scope_pattern(pattern: str) -> str:
            return pattern.replace("\r", " ").replace("\n", " ").replace("`", "")[:240]

        allowed_files_desc = "、".join(
            f"`{_format_scope_pattern(p)}`" for p in matched_files
        )
        all_exact_files = all(
            not p.endswith("/")
            and not any(ch in p for ch in "*?[")
            and bool(Path(p.rsplit("/", 1)[-1]).suffix)
            for p in matched_files
        )
        scope_label = "精确指定的研究文件路径" if all_exact_files else "受限的研究路径范围"
        scope_target = "允许文件" if all_exact_files else "允许路径/模式匹配的位置"
        if is_v1:
            overflow = (
                "若产生超出上述允许范围的新调研文档，请精炼写入最终回复交由外层主控通过 `hflow research promote` 沉淀。"
            )
        else:
            overflow = (
                "若产生超出上述允许范围的新调研文档，请通过 `hflow artifact add --file <path> --kind research` 发布，"
                "并在 `hflow note add` 留下路径指引，由外层主控通过 `hflow research promote` 沉淀。"
            )
        return (
            f"{_io.WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 严禁将最终研究报告、架构设计、RFC 或调研结论沉淀在 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch`、`.gemini/`、`.codex/`、`/tmp`（`$TMPDIR`）或仅留在 `$HFLOW_HOME/runs/<id>/artifacts`。\n"
            f"- 当前 `allowed_paths` 仅允许写入{scope_label}：{allowed_files_desc}。请仅写入上述{scope_target}，文中一律使用隐私干净的仓库相对路径，严禁在 `{norm_dir}/` 下的其它路径新建或修改文件。\n"
            f"- {overflow}"
        )

    if is_v1:
        escalation = "若产生超出当前改动范围的深度调研结论，请精炼写入最终回复交由外层主控通过 `hflow research promote` 沉淀。"
    else:
        escalation = (
            "若产生超出当前改动范围的深度调研报告，请暂存于工作区并通过 `hflow artifact add --file <path> --kind research` 发布，"
            "同时在 `hflow note add` 留下路径指引，由外层主控通过 `hflow research promote` 沉淀。"
        )
    return (
        f"{_io.WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
        f"- 严禁将调研报告或计划写入 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch` 或 `/tmp`（`$TMPDIR`）；"
        f"同时严格遵守 `allowed_paths`，不要越界直接写入 `{norm_dir}/`。\n"
        f"- {escalation}"
    )


def _sanitize_context_field(text: str, *, max_len: int, selftest_mod: Any = None) -> str:
    raw = str(text or "")
    if not raw:
        return ""
    if selftest_mod is None:
        if __package__:
            from . import selftest as selftest_mod
        else:
            from hflow import selftest as selftest_mod
    redacted = selftest_mod.redact_incident_text(raw)
    cleaned = re.sub(r"[\x00-\x1f\x7f]+", " ", redacted)
    cleaned = cleaned.replace("```", "").replace("`", "'").replace("[", "(").replace("]", ")")
    collapsed = " ".join(cleaned.split()).strip()
    if len(collapsed) > max_len:
        collapsed = collapsed[: max_len - 1].rstrip() + "…"
    if collapsed and selftest_mod.assert_privacy_clean(
        collapsed, strict=True, allow_test_placeholders=False,
    ):
        return ""
    return collapsed


def format_briefing_research_context(
    repo_path: str | Path,
    *,
    research_dir: str | None = None,
    max_topics: int | None = None,
    max_chars: int | None = None,
    role: str = "worker",
    runner: str = "",
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> str:
    """Format a bounded, sanitized read-only summary of existing research topics for briefings.

    Derives metadata strictly from sanitized ``SUMMARY.md`` frontmatter / topic directory
    names (never raw document body excerpts) and scrubs/verifies every rendered field via
    ``selftest.redact_incident_text`` + ``selftest.assert_privacy_clean``.

    Returns ``""`` when disabled via ``HFLOW_RESEARCH_CONTEXT=0`` or policy, for
    ``qa_fix`` / ``mock`` workers, or when 0 eligible topics exist.
    """
    if _is_qa_fix_role(role) or _resolve_runner_cli(runner) == "mock":
        return ""
    environ = os.environ if env is None else env
    env_flag = _io._coerce_bool_env(environ.get(_io.ENV_HFLOW_RESEARCH_CONTEXT))
    if env_flag is False:
        return ""

    try:
        resolution = _io.resolve_research_root(
            repo_path,
            cli_research_dir=research_dir,
            spec_policy=spec_policy,
            home=home,
            env=environ,
            strict_config=False,
        )
    except _io.ResearchError:
        return ""

    eff_inject = True if env_flag is True else bool(resolution.effective_policy.get("inject_context", True))
    if not eff_inject:
        return ""

    eff_max_topics = (
        _io._clamp_int(max_topics, 0, 50, _io.DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS)
        if max_topics is not None
        else _io._clamp_int(
            resolution.effective_policy.get("max_context_topics"),
            0, 50, _io.DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS,
        )
    )
    eff_max_chars = (
        _io._clamp_int(max_chars, 0, 8000, _io.DEFAULT_RESEARCH_MAX_CONTEXT_CHARS)
        if max_chars is not None
        else _io._clamp_int(
            resolution.effective_policy.get("max_context_chars"),
            0, 8000, _io.DEFAULT_RESEARCH_MAX_CONTEXT_CHARS,
        )
    )
    if eff_max_topics <= 0 or eff_max_chars <= 0:
        return ""

    try:
        # Never extract raw Markdown body excerpts into worker briefings
        topics, _ = _index._scan_topics(resolution, include_body_excerpts=False)
    except _io.ResearchError:
        return ""

    active = [t for t in topics if t.status == "active"]
    completed = [t for t in topics if t.status == "completed"]
    ordered = [*active, *completed][:eff_max_topics]
    if not ordered:
        return ""

    if __package__:
        from . import selftest as selftest_mod
    else:
        from hflow import selftest as selftest_mod

    safe_rel_dir = _sanitize_context_field(resolution.relative_dir, max_len=160, selftest_mod=selftest_mod)
    if not safe_rel_dir:
        return ""

    header_lines = [
        _io.RESEARCH_CONTEXT_HEADER,
        f"目录: `{safe_rel_dir}/`（只读历史研究索引；如需详情请运行 `hflow research show <topic_id>` 或直接读取对应文件；请以当前代码库现状为准。）",
    ]
    base_text = "\n".join(header_lines)
    if len(base_text) >= eff_max_chars:
        return ""
    if selftest_mod.assert_privacy_clean(base_text, strict=True, allow_test_placeholders=False):
        return ""

    lines = list(header_lines)
    current_len = len(base_text)
    added_topics = 0
    for topic in ordered:
        tid = _sanitize_context_field(topic.topic_id, max_len=96, selftest_mod=selftest_mod)
        if not tid:
            continue
        tdate = _sanitize_context_field(topic.date or "undated", max_len=16, selftest_mod=selftest_mod) or "undated"
        tstatus = _sanitize_context_field(topic.status, max_len=16, selftest_mod=selftest_mod) or "active"
        ttitle = _sanitize_context_field(topic.title, max_len=100, selftest_mod=selftest_mod)
        tsummary = _sanitize_context_field(topic.summary, max_len=140, selftest_mod=selftest_mod)
        doc_count = len(topic.documents)
        entry = f"- {tdate} `{tid}` ({tstatus}, {doc_count} docs)"
        if ttitle:
            entry = f"{entry}: {ttitle}"
        if tsummary:
            entry = f"{entry} — {tsummary}"
        if selftest_mod.assert_privacy_clean(entry, strict=True, allow_test_placeholders=False):
            continue
        needed = 1 + len(entry)
        if current_len + needed > eff_max_chars:
            remaining = eff_max_chars - current_len - 1
            if remaining >= 32:
                truncated = entry[: remaining - 1].rstrip() + "…"
                if not selftest_mod.assert_privacy_clean(
                    truncated, strict=True, allow_test_placeholders=False,
                ):
                    lines.append(truncated)
                    added_topics += 1
            break
        lines.append(entry)
        current_len += needed
        added_topics += 1

    if added_topics == 0:
        return ""
    rendered = "\n".join(lines)[:eff_max_chars]
    if selftest_mod.assert_privacy_clean(rendered, strict=True, allow_test_placeholders=False):
        return ""
    return rendered


# ---------------------------------------------------------------------------
# Worktree and run lifecycle
# ---------------------------------------------------------------------------


def discover_worktree_research(
    worktree_path: str | Path,
    *,
    research_dir: str = "",
    base_sha: str = "",
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Return committed_new, dirty_tracked, untracked, and ignored files under ``<research_dir>``."""
    return _io._discover_worktree_research(
        worktree_path, research_dir=research_dir, base_sha=base_sha, home=home, env=env,
    )


def audit_run_research(
    repo_path: str | Path,
    *,
    ledger: Any = None,
    run_id: str = "",
    work_dir: str | Path | None = None,
    research_dir: str | None = None,
    spec_policy: Any = None,
    base_sha: str = "",
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Summarize committed, dirty, unpromoted artifact, secondary-worktree research files & INDEX staleness."""
    primary_root = Path(work_dir).expanduser().resolve() if work_dir is not None else Path(repo_path).expanduser().resolve()
    resolution = _io.resolve_research_root(
        primary_root,
        cli_research_dir=research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=False,
    )

    eff_base_sha = base_sha.strip()
    active_ledger = ledger
    if not eff_base_sha and active_ledger is not None and run_id:
        try:
            run_rec = active_ledger.get_run(run_id)
            if isinstance(run_rec, dict):
                eff_base_sha = str(run_rec.get("base_sha") or "")
        except Exception:
            pass

    primary = _io._facade_hook("discover_worktree_research", discover_worktree_research)(
        resolution.workspace_root,
        research_dir=resolution.relative_dir,
        base_sha=eff_base_sha,
        home=home,
        env=env,
    )

    index_stale = False
    try:
        topics, _ = _index._scan_topics(resolution)
        idx_exists, _ = _io._facade_hook("_lstat_contained_exists", _io._lstat_contained_exists)(
            resolution.workspace_root, (*tuple(resolution.relative_dir.split("/")), _io.INDEX_FILENAME),
        )
        if topics or idx_exists:
            idx_check = _io._facade_hook("sync_index", _index.sync_index)(
                resolution.workspace_root,
                check_only=True,
                cli_research_dir=resolution.relative_dir,
                spec_policy=spec_policy,
                home=home,
                env=env,
            )
            index_stale = bool(idx_check.get("stale", False))
    except _io.ResearchError:
        index_stale = False

    promoted_sha256s: set[str] = set()
    promoted_uris: set[str] = set()
    unpromoted_artifacts: list[dict[str, Any]] = []
    secondary_worktrees: list[dict[str, Any]] = []

    if active_ledger is not None and run_id:
        try:
            for ev in active_ledger.list_events(run_id, event_types=["research.promoted"], limit=500):
                payload = ev.payload if isinstance(ev.payload, dict) else {}
                for sha in payload.get("sha256s") or ():
                    if isinstance(sha, str) and sha:
                        promoted_sha256s.add(sha)
                for uri in payload.get("source_uris") or ():
                    if isinstance(uri, str) and uri:
                        promoted_uris.add(uri)
        except Exception:
            pass

        try:
            for manifest in active_ledger.list_manifests(run_id):
                for entry in manifest.entries:
                    if entry.kind not in _io.RESEARCH_ARTIFACT_KINDS:
                        continue
                    if entry.sha256 in promoted_sha256s or entry.uri in promoted_uris:
                        continue
                    unpromoted_artifacts.append({
                        "manifest_id": manifest.manifest_id,
                        "task_id": manifest.task_id,
                        "attempt_id": manifest.attempt_id,
                        "kind": entry.kind,
                        "uri": entry.uri,
                        "sha256": entry.sha256,
                        "size_bytes": entry.size_bytes,
                    })
        except Exception:
            pass

        try:
            repo_ws = _io._resolve_workspace_root(repo_path)
        except _io.ResearchError:
            repo_ws = Path(repo_path).expanduser().resolve()
        seen_wts = {resolution.workspace_root, repo_ws}
        try:
            attempts = active_ledger.list_attempts(run_id)
        except Exception:
            attempts = []
        for attempt in attempts:
            if str(attempt.get("host") or "local") not in ("", "local"):
                continue
            raw_wt = attempt.get("work_dir")
            if not isinstance(raw_wt, str) or not raw_wt.strip() or "\0" in raw_wt:
                continue
            wt_path = Path(raw_wt).expanduser()
            if wt_path.is_symlink() or not wt_path.is_dir():
                continue
            wt_resolved = wt_path.resolve()
            if wt_resolved in seen_wts:
                continue
            seen_wts.add(wt_resolved)
            try:
                sec = _io._facade_hook("discover_worktree_research", discover_worktree_research)(
                    wt_resolved,
                    research_dir=resolution.relative_dir,
                    base_sha=eff_base_sha,
                    home=home,
                    env=env,
                )
            except _io.ResearchError:
                continue
            sec_files = [
                f for f in sec["all_files"]
                if not _index.is_skippable_generated_root_index(
                    wt_resolved, f, sec["research_dir"], base_sha=eff_base_sha,
                )
            ]
            if sec_files:
                secondary_worktrees.append({
                    "attempt_id": str(attempt.get("attempt_id") or ""),
                    "task_id": str(attempt.get("task_id") or ""),
                    "work_dir": str(wt_resolved),
                    "branch": str(attempt.get("branch") or ""),
                    "files": sec_files,
                })

    dirty_files = sorted(set(primary["dirty_tracked"]) | set(primary["untracked"]) | set(primary["ignored"]))
    committed_files = list(primary["committed_new"])
    secondary_file_count = sum(len(item["files"]) for item in secondary_worktrees)

    notes: list[str] = []
    branch_files = sorted(set(committed_files) | set(dirty_files))
    if branch_files:
        notes.append(f"Research docs in branch: {len(branch_files)} file(s) under {resolution.relative_dir}")
    if index_stale:
        notes.append(f"Research {_io.INDEX_FILENAME} is stale and will be updated on --apply")
    if unpromoted_artifacts:
        hint = f"hflow research promote --from-run {run_id} --topic <slug>" if run_id else "hflow research promote"
        notes.append(f"Unpromoted research artifacts ({len(unpromoted_artifacts)}) — run: {hint}")
    if secondary_file_count:
        notes.append(
            f"Secondary worktree research files ({secondary_file_count}) will be salvaged to run artifacts before cleanup"
        )

    has_activity = bool(branch_files or index_stale or unpromoted_artifacts or secondary_worktrees)
    promote_hint = (
        f"hflow research promote --from-run {run_id} --topic <slug>"
        if run_id and (unpromoted_artifacts or secondary_worktrees)
        else ""
    )
    return {
        "run_id": run_id,
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "primary_worktree": primary,
        "committed_files": committed_files,
        "dirty_files": dirty_files,
        "index_stale": index_stale,
        "unpromoted_artifacts": unpromoted_artifacts,
        "secondary_worktrees": secondary_worktrees,
        "promoted_count": len(promoted_sha256s),
        "has_activity": has_activity,
        "notes": notes,
        "promote_hint": promote_hint,
    }


def salvage_worktree_research(
    worktree_path: str | Path,
    *,
    ledger: Any,
    memory: Any = None,
    run_id: str,
    task_id: str,
    attempt_id: str,
    research_dir: str = "",
    base_sha: str = "",
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Before force-removing a worktree, copy unmerged/untracked/ignored research files into run artifacts."""
    raw_wt = Path(worktree_path).expanduser()
    if raw_wt.is_symlink():
        raise _io.ResearchPathError(f"Worktree path must not be a symbolic link: {worktree_path}")
    wt = raw_wt.resolve()
    disc = _io._facade_hook("discover_worktree_research", discover_worktree_research)(
        wt, research_dir=research_dir, base_sha=base_sha, home=home, env=env,
    )
    rel_files = [
        f for f in disc["all_files"]
        if not _index.is_skippable_generated_root_index(wt, f, disc["research_dir"], base_sha=base_sha)
    ]
    if not rel_files:
        return {
            "salvaged": False,
            "count": 0,
            "manifest_id": "",
            "files": [],
            "uris": [],
            "event_id": "",
            "promote_hint": "",
            "skipped": [],
            "errors": [],
            "complete": True,
        }

    attempt = ledger.get_attempt(attempt_id) if hasattr(ledger, "get_attempt") else None
    attempt_matches_wt = bool(
        isinstance(attempt, dict)
        and attempt.get("work_dir")
        and Path(str(attempt["work_dir"])).expanduser().resolve() == wt
    )
    direct_wt_publish = attempt_matches_wt and not any("\\" in r for r in rel_files)

    verified_rels: list[str] = []
    verified_payloads: list[tuple[str, bytes]] = []
    skipped: list[str] = []
    errors: list[str] = []
    total_size = 0
    for rel in rel_files:
        max_files = _io._facade_hook("MAX_PROMOTE_FILES", _io.MAX_PROMOTE_FILES)
        if len(verified_rels) >= max_files:
            skipped.append(rel)
            errors.append(f"{rel}: exceeds max salvage file count ({max_files})")
            continue
        parts = tuple(p for p in rel.split("/") if p)
        if direct_wt_publish:
            try:
                open_source = _io._facade_hook(
                    "open_regular_contained_nofollow", _io.open_regular_contained_nofollow,
                )
                fd, info = open_source(wt, parts, allow_literal_backslash=True)
                os.close(fd)
            except (FileNotFoundError, _io.ResearchPathError, OSError) as exc:
                skipped.append(rel)
                errors.append(f"{rel}: {exc}")
                continue
            max_file_bytes = _io._facade_hook("MAX_RESEARCH_FILE_BYTES", _io.MAX_RESEARCH_FILE_BYTES)
            if info.st_size > max_file_bytes:
                skipped.append(rel)
                errors.append(f"{rel}: exceeds max file size ({max_file_bytes} bytes)")
                continue
            max_total_bytes = _io._facade_hook("MAX_PROMOTE_TOTAL_BYTES", _io.MAX_PROMOTE_TOTAL_BYTES)
            if total_size + info.st_size > max_total_bytes:
                skipped.append(rel)
                errors.append(f"{rel}: exceeds max total salvage size ({max_total_bytes} bytes)")
                continue
            total_size += info.st_size
            verified_rels.append(rel)
        else:
            try:
                read_source = _io._facade_hook("read_regular_contained", _io.read_regular_contained)
                max_file_bytes = _io._facade_hook("MAX_RESEARCH_FILE_BYTES", _io.MAX_RESEARCH_FILE_BYTES)
                data = read_source(wt, parts, max_bytes=max_file_bytes, allow_literal_backslash=True)
            except (FileNotFoundError, _io.ResearchPathError, OSError) as exc:
                skipped.append(rel)
                errors.append(f"{rel}: {exc}")
                continue
            max_total_bytes = _io._facade_hook("MAX_PROMOTE_TOTAL_BYTES", _io.MAX_PROMOTE_TOTAL_BYTES)
            if total_size + len(data) > max_total_bytes:
                skipped.append(rel)
                errors.append(f"{rel}: exceeds max total salvage size ({max_total_bytes} bytes)")
                continue
            total_size += len(data)
            verified_rels.append(rel)
            verified_payloads.append((rel, data))

    if not verified_rels:
        return {
            "salvaged": False,
            "count": 0,
            "manifest_id": "",
            "files": [],
            "uris": [],
            "event_id": "",
            "promote_hint": "",
            "skipped": skipped,
            "errors": errors,
            "complete": False,
        }

    mem = memory
    if mem is None:
        if __package__:
            from . import memory as memory_mod
        else:
            from hflow import memory as memory_mod

        mem = memory_mod.SharedMemory(ledger)

    head_sha = _io._git_head_sha(wt)
    run_dir = ledger.run_dir(run_id)
    if run_dir.is_symlink():
        raise _io.ResearchPathError(f"Run directory must not be a symbolic link: {run_dir}")
    run_dir.mkdir(parents=True, exist_ok=True)

    staged_dir: Path | None = None
    try:
        publish_files: list[tuple[str, Path | str]] = []
        if direct_wt_publish:
            for rel in verified_rels:
                publish_files.append(("research_salvage", wt.joinpath(*rel.split("/"))))
        else:
            staged_dir = Path(tempfile.mkdtemp(prefix=".salvage-", dir=run_dir))
            used_names_cf: set[str] = set()
            for rel, data in verified_payloads:
                base_name = Path(rel).name.replace("\\", "_") or "salvaged"
                name = base_name
                counter = 2
                while name.casefold() in used_names_cf or (staged_dir / name).exists():
                    name = f"{counter}-{base_name}"
                    counter += 1
                used_names_cf.add(name.casefold())
                dest = staged_dir / name
                fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    handle = os.fdopen(fd, "wb")
                except BaseException:
                    os.close(fd)
                    raise
                with handle:
                    handle.write(data)
                publish_files.append(("research_salvage", dest))

        manifest = mem.publish_artifact(
            run_id,
            task_id,
            attempt_id,
            base_sha=base_sha,
            subject_sha=head_sha,
            files=publish_files,
            actor="coordinator",
        )
    except Exception as exc:
        errors.append(f"publish_artifact failed: {exc}")
        return {
            "salvaged": False,
            "count": 0,
            "manifest_id": "",
            "files": [],
            "uris": [],
            "event_id": "",
            "promote_hint": "",
            "skipped": list(dict.fromkeys([*skipped, *verified_rels])),
            "errors": errors,
            "complete": False,
        }
    finally:
        if staged_dir is not None:
            shutil.rmtree(staged_dir, ignore_errors=True)

    if len(manifest.entries) != len(verified_rels):
        errors.append(
            f"Published {len(manifest.entries)} artifact entry(ies) for {len(verified_rels)} verified file(s)"
        )

    complete = (
        not skipped
        and not errors
        and len(verified_rels) == len(rel_files)
        and len(manifest.entries) == len(rel_files)
    )
    promote_hint = f"hflow research promote --from-run {run_id} --topic <slug>"
    event_id = _io._emit_research_event(
        ledger,
        run_id,
        "research.salvaged",
        {
            "worktree_path": str(wt),
            "research_dir": disc["research_dir"],
            "manifest_id": manifest.manifest_id,
            "files": verified_rels,
            "uris": [entry.uri for entry in manifest.entries],
            "skipped": skipped,
            "errors": errors,
            "complete": complete,
            "promote_hint": promote_hint,
        },
        task_id=task_id,
        attempt_id=attempt_id,
        subject_sha=head_sha,
        home=home,
    )
    return {
        "salvaged": True,
        "count": len(manifest.entries),
        "manifest_id": manifest.manifest_id,
        "files": verified_rels,
        "uris": [entry.uri for entry in manifest.entries],
        "event_id": event_id,
        "promote_hint": promote_hint,
        "skipped": skipped,
        "errors": errors,
        "complete": complete,
    }
