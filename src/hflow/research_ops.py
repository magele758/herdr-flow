"""Research topic initialization and coordinator promotion workflows."""

from __future__ import annotations

import codecs
from dataclasses import dataclass
from datetime import date as date_cls
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Any, Mapping, Sequence

if __package__:
    from . import research_io as _io
    from . import research_index as _index
    from .contracts import utc_now_iso
else:  # Direct-module imports
    import research_io as _io
    import research_index as _index
    from hflow.contracts import utc_now_iso


_facade_hook = _io._facade_hook
_discover_worktree_research = _io._discover_worktree_research
INDEX_FILENAME = _io.INDEX_FILENAME
MAX_PROMOTE_TOTAL_BYTES = _io.MAX_PROMOTE_TOTAL_BYTES
MAX_TEXT_READ_BYTES = _io.MAX_TEXT_READ_BYTES
RESEARCH_ARTIFACT_KINDS = _io.RESEARCH_ARTIFACT_KINDS
ResearchConflictError = _io.ResearchConflictError
ResearchError = _io.ResearchError
ResearchNotFoundError = _io.ResearchNotFoundError
ResearchPathError = _io.ResearchPathError
ResearchPrivacyError = _io.ResearchPrivacyError
ResearchRootResolution = _io.ResearchRootResolution
SUMMARY_FILENAME = _io.SUMMARY_FILENAME
TopicRecord = _io.TopicRecord
VALID_TOPIC_STATUSES = _io.VALID_TOPIC_STATUSES


def init_topic(
    repo_path: str | Path,
    slug: str,
    *,
    title: str = "",
    date: str = "",
    tags: Sequence[str] = (),
    status: str = "",
    summary: str = "",
    run_id: str = "",
    docs: Sequence[str] = (),
    reuse: bool = False,
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
    ledger: Any = None,
    formation: str = "",
) -> dict[str, Any]:
    """Scaffold ``<research_dir>/<YYYY-MM-DD>-<slug>/SUMMARY.md`` (+ optional stubs) and update ``INDEX.md``."""
    resolution = _io.resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    norm_slug = _index.normalize_slug(slug)
    date_str = _index._validate_iso_date(date)
    requested_status = str(status or "").strip().lower()
    if requested_status and requested_status not in VALID_TOPIC_STATUSES:
        raise ResearchError(
            f"Invalid topic status {status!r}; expected one of: {', '.join(VALID_TOPIC_STATUSES)}"
        )

    topic_id = f"{date_str}-{norm_slug}"
    research_parts = tuple(resolution.relative_dir.split("/"))
    topic_parts = (*research_parts, topic_id)
    _io.verify_contained_dir_nofollow(resolution.workspace_root, topic_parts)

    validated_docs: list[tuple[str, ...]] = []
    for doc_name in docs:
        doc_parts = _io._validate_topic_subpath(doc_name, allow_nested=True, forbid_summary=True)
        validated_docs.append(doc_parts)

    from contextlib import nullcontext

    eff_home = _io._effective_home(home, os.environ if env is None else env)
    lock_cm: Any = (
        nullcontext()
        if dry_run
        else _facade_hook('_research_repo_lock', _io._research_repo_lock)(resolution.workspace_root, eff_home=eff_home)
    )
    with lock_cm:
        return _init_topic_locked(
            resolution=resolution,
            norm_slug=norm_slug,
            date_str=date_str,
            requested_status=requested_status,
            topic_id=topic_id,
            research_parts=research_parts,
            topic_parts=topic_parts,
            validated_docs=validated_docs,
            title=title,
            tags=tags,
            summary=summary,
            run_id=run_id,
            reuse=reuse,
            dry_run=dry_run,
            spec_policy=spec_policy,
            home=home,
            env=env,
            ledger=ledger,
            formation=formation,
        )


def _init_topic_locked(
    *,
    resolution: ResearchRootResolution,
    norm_slug: str,
    date_str: str,
    requested_status: str,
    topic_id: str,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    validated_docs: list[tuple[str, ...]],
    title: str,
    tags: Sequence[str],
    summary: str,
    run_id: str,
    reuse: bool,
    dry_run: bool,
    spec_policy: Any,
    home: Path | None,
    env: Mapping[str, str] | None,
    ledger: Any,
    formation: str,
) -> dict[str, Any]:
    existed, is_sym = _facade_hook('_lstat_contained_exists', _io._lstat_contained_exists)(
        resolution.workspace_root, topic_parts,
    )
    if is_sym:
        raise ResearchPathError(f"Topic path is a symbolic link: {'/'.join(topic_parts)}")
    if existed and not reuse:
        raise ResearchConflictError(
            f"Research topic already exists: {resolution.relative_dir}/{topic_id} (pass --reuse to update)"
        )

    existing_fm: dict[str, Any] = {}
    existing_body = ""
    summary_exists = False
    if existed:
        try:
            raw_sum = _facade_hook('read_regular_contained', _io.read_regular_contained)(
                resolution.workspace_root, (*topic_parts, SUMMARY_FILENAME),
            ).decode("utf-8", errors="replace")
            existing_fm, existing_body = _index.parse_frontmatter(raw_sum)
            summary_exists = True
        except FileNotFoundError:
            summary_exists = False

    norm_status = requested_status or _index._scalar_str(existing_fm.get("status")).lower() or "active"
    if norm_status not in VALID_TOPIC_STATUSES:
        norm_status = "active"

    topic_title = _index._clean_single_line(
        title or _index._scalar_str(existing_fm.get("title")) or norm_slug.replace("-", " ").title(),
        max_len=160,
    )
    merged_tags = _index._dedup_str_list(
        [*(_index._dedup_str_list(existing_fm.get("tags"), lowercase=True)), *tags],
        lowercase=True,
        sort_items=True,
    )
    merged_runs = _index._dedup_str_list(
        [*(_index._dedup_str_list(existing_fm.get("run_ids"))), *([run_id] if run_id.strip() else [])],
    )
    base_sha = _index._scalar_str(existing_fm.get("base_sha")) or _io._git_head_sha(resolution.workspace_root)
    eff_formation = str(formation or _index._scalar_str(existing_fm.get("formation"))).strip()
    eff_summary = _index._clean_single_line(summary or _index._scalar_str(existing_fm.get("summary")))

    warnings: list[str] = []
    effective_validated_docs, planned_doc_rels = _plan_init_stubs(
        resolution, topic_parts, validated_docs, existed=existed, warnings=warnings,
    )

    # Start from existing_fm so superseded_by and custom keys survive --reuse
    meta: dict[str, Any] = dict(existing_fm)
    meta.update({
        "schema_version": 1,
        "topic_id": topic_id,
        "title": topic_title,
        "date": date_str,
        "status": norm_status,
        "summary": eff_summary,
    })
    if merged_tags:
        meta["tags"] = merged_tags
    if merged_runs:
        meta["run_ids"] = merged_runs
    if base_sha:
        meta["base_sha"] = base_sha
    if eff_formation:
        meta["formation"] = eff_formation
    if planned_doc_rels:
        meta["documents"] = planned_doc_rels
    meta["updated_at"] = utc_now_iso()

    body = existing_body.lstrip("\n") if existing_body.strip() else (
        f"# {topic_title}\n\n"
        f"{eff_summary or '<!-- Summarize key findings, decisions, and references here. -->'}\n"
    )
    summary_content = _index.render_frontmatter(meta) + "\n" + body
    if not summary_content.endswith("\n"):
        summary_content += "\n"
    summary_utf8_len = len(summary_content.encode("utf-8"))
    if summary_utf8_len > MAX_TEXT_READ_BYTES:
        raise ResearchPathError(
            f"{SUMMARY_FILENAME} exceeds {MAX_TEXT_READ_BYTES} byte limit ({summary_utf8_len} bytes)"
        )

    summary_rel = f"{resolution.relative_dir}/{topic_id}/{SUMMARY_FILENAME}"
    created_files: list[str] = []
    if not summary_exists:
        created_files.append(summary_rel)
    for doc_parts in effective_validated_docs:
        full_doc_parts = (*topic_parts, *doc_parts)
        doc_exists, doc_is_sym = _facade_hook('_lstat_contained_exists', _io._lstat_contained_exists)(
            resolution.workspace_root, full_doc_parts,
        )
        if doc_is_sym:
            raise ResearchPathError(f"Stub path is a symbolic link: {'/'.join(full_doc_parts)}")
        if not doc_exists:
            created_files.append(f"{resolution.relative_dir}/{topic_id}/{'/'.join(doc_parts)}")

    preflight_index_leaf, existing_index_raw = _read_existing_index(resolution, research_parts)

    if dry_run:
        return {
            "ok": True,
            "action": "init",
            "dry_run": True,
            "reused": existed,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "topic_id": topic_id,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "summary_path": summary_rel,
            "created_files": created_files,
            "index_updated": True,
            "warnings": warnings,
        }

    if existing_index_raw is not None:
        _preflight_init_index_update(
            resolution, research_parts, topic_parts, preflight_index_leaf, existing_index_raw,
            meta=meta, body=body, planned_doc_rels=planned_doc_rels,
            effective_validated_docs=effective_validated_docs,
            norm_slug=norm_slug, date_str=date_str, norm_status=norm_status, eff_summary=eff_summary,
            merged_tags=merged_tags, merged_runs=merged_runs, base_sha=base_sha, eff_formation=eff_formation,
        )

    _publish_init_topic(
        resolution, research_parts, topic_parts, topic_id,
        summary_content=summary_content, effective_validated_docs=effective_validated_docs, reuse=reuse,
    )

    index_res = _facade_hook('sync_index', _index.sync_index)(
        resolution.workspace_root,
        dry_run=False,
        cli_research_dir=resolution.relative_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
    )
    event_id = _io._emit_research_event(
        ledger,
        run_id,
        "research.initialized",
        {
            "topic_id": topic_id,
            "research_dir": resolution.relative_dir,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "reused": existed,
        },
        subject_sha=base_sha,
        home=home,
    )
    return {
        "ok": True,
        "action": "init",
        "dry_run": False,
        "reused": existed,
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "topic_id": topic_id,
        "topic_path": f"{resolution.relative_dir}/{topic_id}",
        "summary_path": summary_rel,
        "created_files": created_files,
        "index_updated": bool(index_res.get("updated", False)),
        "event_id": event_id,
        "warnings": [*warnings, *index_res.get("warnings", [])],
    }


def _plan_init_stubs(
    resolution: ResearchRootResolution,
    topic_parts: tuple[str, ...],
    validated_docs: list[tuple[str, ...]],
    *,
    existed: bool,
    warnings: list[str],
) -> tuple[list[tuple[str, ...]], list[str]]:
    """Validate stub paths and resolve aliases before creating any topic files."""
    existing_docs: list[str] = []
    if existed:
        existing_docs = _index._list_topic_documents_nofollow(resolution.workspace_root, topic_parts, warnings)
    topic_probe_path = resolution.workspace_root.joinpath(*topic_parts)
    ci_fs = _facade_hook('_fs_is_case_insensitive', _io._fs_is_case_insensitive)(topic_probe_path)
    existing_doc_by_key: dict[str, str] = {
        _io._fs_rel_key(d, ci_fs=ci_fs): d for d in existing_docs
    }
    effective_validated_docs: list[tuple[str, ...]] = []
    effective_doc_rels: set[str] = set(existing_docs)
    for doc_parts in validated_docs:
        rel = "/".join(doc_parts)
        key = _io._fs_rel_key(rel, ci_fs=ci_fs)
        if key in existing_doc_by_key:
            continue
        existing_doc_by_key[key] = rel
        effective_doc_rels.add(rel)
        effective_validated_docs.append(doc_parts)
    # Reject file-vs-directory conflicts among existing docs and requested stubs (e.g., 'Notes'
    # alongside 'notes/details.md' on a case-insensitive or Unicode-normalizing volume) BEFORE dry_run.
    file_part_keys: dict[tuple[str, ...], str] = {
        (_io._fs_rel_key(SUMMARY_FILENAME, ci_fs=ci_fs),): SUMMARY_FILENAME,
    }
    dir_prefix_keys: dict[tuple[str, ...], str] = {}
    for rel in sorted(effective_doc_rels):
        key_parts = tuple(_io._fs_rel_key(seg, ci_fs=ci_fs) for seg in rel.split("/"))
        file_part_keys[key_parts] = rel
        for depth in range(1, len(key_parts)):
            dir_prefix_keys.setdefault(key_parts[:depth], rel)
    for f_key, f_rel in file_part_keys.items():
        if f_key in dir_prefix_keys:
            raise ResearchPathError(
                f"Conflicting file and directory stub paths: {f_rel!r} vs {dir_prefix_keys[f_key]!r}"
            )
    for doc_parts in effective_validated_docs:
        for depth in range(1, len(doc_parts)):
            anc_parts = (*topic_parts, *doc_parts[:depth])
            anc_exists, anc_is_sym = _facade_hook('_lstat_contained_exists', _io._lstat_contained_exists)(
                resolution.workspace_root, anc_parts,
            )
            if anc_is_sym:
                raise ResearchPathError(f"Stub parent path is a symbolic link: {'/'.join(anc_parts)}")
            if anc_exists:
                anc_path = resolution.workspace_root.joinpath(*anc_parts)
                if not anc_path.is_dir():
                    raise ResearchPathError(
                        f"Stub parent conflicts with existing non-directory: {'/'.join(doc_parts[:depth])}"
                    )
        leaf_parts = (*topic_parts, *doc_parts)
        leaf_exists, leaf_is_sym = _facade_hook('_lstat_contained_exists', _io._lstat_contained_exists)(
            resolution.workspace_root, leaf_parts,
        )
        if leaf_is_sym:
            raise ResearchPathError(f"Stub path is a symbolic link: {'/'.join(leaf_parts)}")
        if leaf_exists and resolution.workspace_root.joinpath(*leaf_parts).is_dir():
            raise ResearchPathError(
                f"Stub path conflicts with existing directory: {'/'.join(doc_parts)}"
            )
    return effective_validated_docs, sorted(effective_doc_rels)


def _read_existing_index(
    resolution: ResearchRootResolution,
    research_parts: tuple[str, ...],
) -> tuple[str, str | None]:
    """Validate root-index sentinels using the exact on-disk file spelling."""
    preflight_index_leaf = _index._resolve_existing_index_leaf(resolution.workspace_root, research_parts)
    try:
        existing_index_raw = _facade_hook('read_regular_contained', _io.read_regular_contained)(
            resolution.workspace_root, (*research_parts, preflight_index_leaf),
        ).decode("utf-8", errors="surrogateescape")
    except FileNotFoundError:
        existing_index_raw = None
    if existing_index_raw is not None:
        _index._validate_index_sentinels(existing_index_raw)
    return preflight_index_leaf, existing_index_raw


def _assert_index_exchange_available(
    resolution: ResearchRootResolution,
    research_parts: tuple[str, ...],
    index_leaf: str,
    existing_index: str,
    prospective_block: str,
) -> None:
    """Require atomic exchange before changing any topic files if the index will change."""
    rendered = _index._splice_index_document(existing_index, prospective_block, [])
    if existing_index.encode("utf-8", errors="surrogateescape") == rendered.encode(
        "utf-8", errors="surrogateescape",
    ):
        return
    if not _io._probe_atomic_exchange_supported(resolution.workspace_root, research_parts):
        raise ResearchPathError(
            f"Atomic exchange unavailable for conflict-checked update of {resolution.relative_dir}/{index_leaf}"
        )


def _preflight_init_index_update(
    resolution: ResearchRootResolution,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    index_leaf: str,
    existing_index_raw: str,
    *,
    meta: dict[str, Any],
    body: str,
    planned_doc_rels: list[str],
    effective_validated_docs: list[tuple[str, ...]],
    norm_slug: str,
    date_str: str,
    norm_status: str,
    eff_summary: str,
    merged_tags: list[str],
    merged_runs: list[str],
    base_sha: str,
    eff_formation: str,
) -> None:
    """Predict the updated topic row and check the existing index's publication path."""
    topic_id = meta["topic_id"]
    cur_topics, _ = _index._scan_topics(resolution)
    prosp_init_docs = [
        d for d in planned_doc_rels
        if not any(part.startswith(".") for part in d.split("/"))
    ]
    prosp_init_derived_title, prosp_init_derived_summary = (
        _index._extract_markdown_heading_and_excerpt(body)
        if body
        else ("", "")
    )
    if not prosp_init_derived_title:
        first_md = next((d for d in prosp_init_docs if d.lower().endswith(".md")), "")
        if first_md:
            stub_rels = {"/".join(parts) for parts in effective_validated_docs}
            raw_md = ""
            try:
                raw_md = _facade_hook('read_regular_contained', _io.read_regular_contained)(
                    resolution.workspace_root, (*topic_parts, *first_md.split("/")),
                    max_bytes=256 * 1024,
                ).decode("utf-8", errors="replace")
            except FileNotFoundError:
                if first_md in stub_rels:
                    stem_title = Path(first_md).stem.replace("-", " ").replace("_", " ").title()
                    raw_md = f"# {stem_title}\n"
            except ResearchPathError:
                raw_md = ""
            if raw_md:
                md_fm, md_body = _index.parse_frontmatter(raw_md)
                prosp_init_derived_title = _index._clean_single_line(
                    _index._scalar_str(md_fm.get("title")), max_len=160,
                )
                if not prosp_init_derived_title:
                    prosp_init_derived_title, fallback_sum = _index._extract_markdown_heading_and_excerpt(md_body)
                    if not prosp_init_derived_summary:
                        prosp_init_derived_summary = fallback_sum
    if not prosp_init_derived_title:
        prosp_init_derived_title = norm_slug.replace("-", " ").replace("_", " ").title()
    prosp_init_summary = eff_summary or prosp_init_derived_summary
    prosp_init_title = _index._clean_single_line(
        _index._scalar_str(meta.get("title"))
        or prosp_init_derived_title
        or norm_slug.replace("-", " ").title(),
        max_len=160,
    )
    prospective_init_topic = TopicRecord(
        topic_id=topic_id,
        slug=norm_slug,
        date=date_str,
        title=prosp_init_title,
        status=norm_status,
        summary=prosp_init_summary,
        tags=merged_tags,
        run_ids=merged_runs,
        base_sha=base_sha,
        formation=eff_formation,
        documents=prosp_init_docs,
        updated_at=_index._scalar_str(meta.get("updated_at")),
        relative_path=f"{resolution.relative_dir}/{topic_id}",
        has_summary=True,
        has_frontmatter=True,
    )
    prosp_topics = [t for t in cur_topics if t.topic_id != topic_id]
    prosp_topics.append(prospective_init_topic)
    prosp_topics.sort(key=lambda t: t.topic_id)
    prosp_topics.sort(key=lambda t: t.date, reverse=True)
    _assert_index_exchange_available(
        resolution, research_parts, index_leaf, existing_index_raw, _index._render_index_block(prosp_topics),
    )


def _publish_init_topic(
    resolution: ResearchRootResolution,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    topic_id: str,
    *,
    summary_content: str,
    effective_validated_docs: list[tuple[str, ...]],
    reuse: bool,
) -> None:
    """Claim a new topic directory and publish its summary and requested stubs."""
    created_topic_ino: tuple[int, int] | None = None
    if not reuse:
        # Atomically claim the brand-new topic directory at the VFS level (and publish SUMMARY.md
        # exclusively) so concurrent non-reuse init calls can never overwrite each other's content.
        _io.mkdir_contained_nofollow(resolution.workspace_root, research_parts)
        rroot_fd = _io._open_dir_chain_nofollow(resolution.workspace_root, research_parts)
        try:
            try:
                os.mkdir(topic_id, dir_fd=rroot_fd)
            except FileExistsError as exc:
                raise ResearchConflictError(
                    f"Research topic already exists: {resolution.relative_dir}/{topic_id} (pass --reuse to update)"
                ) from exc
            st_topic = os.lstat(topic_id, dir_fd=rroot_fd)
            created_topic_ino = (st_topic.st_dev, st_topic.st_ino)
        finally:
            os.close(rroot_fd)
    else:
        _io.mkdir_contained_nofollow(resolution.workspace_root, topic_parts)
    written_rel_files: list[tuple[str, ...]] = []
    attempted_rel_dirs: set[tuple[str, ...]] = set()
    try:
        _facade_hook('atomic_write_contained', _io.atomic_write_contained)(
            resolution.workspace_root,
            (*topic_parts, SUMMARY_FILENAME),
            summary_content,
            exclusive=(not reuse),
        )
        written_rel_files.append((SUMMARY_FILENAME,))
        for doc_parts in effective_validated_docs:
            full_doc_parts = (*topic_parts, *doc_parts)
            try:
                fd, _ = _facade_hook('open_regular_contained_nofollow', _io.open_regular_contained_nofollow)(
                    resolution.workspace_root, full_doc_parts,
                )
                os.close(fd)
            except FileNotFoundError:
                for depth in range(1, len(doc_parts)):
                    attempted_rel_dirs.add(doc_parts[:depth])
                stem_title = Path(doc_parts[-1]).stem.replace("-", " ").replace("_", " ").title()
                try:
                    _facade_hook('atomic_write_contained', _io.atomic_write_contained)(
                        resolution.workspace_root, full_doc_parts, f"# {stem_title}\n", exclusive=True,
                    )
                    written_rel_files.append(doc_parts)
                except ResearchConflictError:
                    if not reuse:
                        raise
    except BaseException:
        if not reuse and created_topic_ino is not None:
            _rollback_init_topic(
                resolution.workspace_root, research_parts, topic_id, created_topic_ino,
                written_rel_files, attempted_rel_dirs,
            )
        raise


def _rollback_init_topic(
    workspace_root: Path,
    research_parts: tuple[str, ...],
    topic_id: str,
    created_topic_ino: tuple[int, int],
    written_rel_files: list[tuple[str, ...]],
    attempted_rel_dirs: set[tuple[str, ...]],
) -> None:
    """Remove the failed initializer's files inside the directory it claimed."""
    # Surgically roll back ONLY the files created by this call inside the exact topic
    # directory inode we created, then rmdir empty subdirs/topic dir (never rmtree).
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        rb_root_fd = _io._open_dir_chain_nofollow(workspace_root, research_parts)
        try:
            topic_fd = os.open(topic_id, dir_flags, dir_fd=rb_root_fd)
            try:
                cur_st = os.fstat(topic_fd)
                if (cur_st.st_dev, cur_st.st_ino) == created_topic_ino:
                    for rel_parts in reversed(written_rel_files):
                        p_fd = topic_fd
                        opened_chain: list[int] = []
                        try:
                            for seg in rel_parts[:-1]:
                                nxt = os.open(seg, dir_flags, dir_fd=p_fd)
                                opened_chain.append(nxt)
                                p_fd = nxt
                            os.unlink(rel_parts[-1], dir_fd=p_fd)
                        except OSError:
                            pass
                        finally:
                            for fd_i in reversed(opened_chain):
                                os.close(fd_i)
                    sub_dirs: set[tuple[str, ...]] = set(attempted_rel_dirs)
                    for rel_parts in written_rel_files:
                        for depth in range(1, len(rel_parts)):
                            sub_dirs.add(rel_parts[:depth])
                    for sub in sorted(sub_dirs, key=len, reverse=True):
                        p_fd = topic_fd
                        opened_chain = []
                        try:
                            for seg in sub[:-1]:
                                nxt = os.open(seg, dir_flags, dir_fd=p_fd)
                                opened_chain.append(nxt)
                                p_fd = nxt
                            os.rmdir(sub[-1], dir_fd=p_fd)
                        except OSError:
                            pass
                        finally:
                            for fd_i in reversed(opened_chain):
                                os.close(fd_i)
            finally:
                os.close(topic_fd)
            try:
                cur_lstat = os.lstat(topic_id, dir_fd=rb_root_fd)
                if (cur_lstat.st_dev, cur_lstat.st_ino) == created_topic_ino:
                    os.rmdir(topic_id, dir_fd=rb_root_fd)
            except OSError:
                pass
        finally:
            os.close(rb_root_fd)
    except OSError:
        pass

@dataclass
class _CandidateSource:
    source: str
    default_rel: str
    data: bytes
    sha256: str
    origin: str  # artifact | note | worktree | external


def _read_external_regular_nofollow(path: Path, *, max_bytes: int = _io.MAX_RESEARCH_FILE_BYTES) -> bytes:
    """Open an external regular file with ``O_NOFOLLOW | O_NONBLOCK`` and enforce size cap."""
    raw_str = str(path)
    if "\0" in raw_str:
        raise ResearchPathError(f"Invalid NUL byte in source path: {raw_str!r}")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError as exc:
        raise ResearchNotFoundError(f"Source file not found: {path}") from exc
    except OSError as exc:
        raise ResearchPathError(f"Refusing to open symlink or inaccessible file {path}: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ResearchPathError(f"Source path is not a regular file: {path}")
        if info.st_size > max_bytes:
            raise ResearchPathError(f"Source file exceeds {max_bytes} byte limit: {path}")
        chunks: list[bytes] = []
        total = 0
        with os.fdopen(fd, "rb", closefd=False) as stream:
            for chunk in iter(lambda: stream.read(65536), b""):
                total += len(chunk)
                if total > max_bytes:
                    raise ResearchPathError(f"Source file exceeded {max_bytes} byte limit: {path}")
                chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _walk_dir_fd_nofollow(
    root_fd: int,
    base_display: Path,
    *,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
    origin: str = "external",
    rel_prefix_start: tuple[str, ...] = (),
    strip_research_dir: str = "",
) -> None:
    """Recursively collect regular files from an already-opened ``dir_fd`` without following symlinks."""

    def _recurse(dir_fd: int, rel_parts: tuple[str, ...]) -> None:
        try:
            names = sorted(os.listdir(dir_fd))
        except OSError as exc:
            raise ResearchPathError(f"Cannot list source directory {base_display}: {exc}") from exc
        for name in names:
            if name.lower() in _io._IGNORED_SCRATCH_BASENAMES:
                continue
            rel_next = (*rel_parts, name)
            rel_posix = "/".join(rel_next)
            if _io._is_sensitive_source_path(rel_posix):
                raise ResearchPathError(f"Refusing to promote sensitive source path: {rel_posix}")
            try:
                st = os.lstat(name, dir_fd=dir_fd)
            except OSError as exc:
                warnings.append(f"Skipped unreadable source entry {rel_posix}: {exc}")
                continue
            if stat.S_ISLNK(st.st_mode):
                raise ResearchPathError(f"Refusing to promote symbolic link inside source directory: {rel_posix}")
            if stat.S_ISDIR(st.st_mode):
                try:
                    sub_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)
                except OSError as exc:
                    raise ResearchPathError(f"Cannot traverse source subdirectory {rel_posix}: {exc}") from exc
                try:
                    _recurse(sub_fd, rel_next)
                finally:
                    os.close(sub_fd)
            elif stat.S_ISREG(st.st_mode):
                if strip_research_dir and _index.is_root_index_rel(rel_posix, strip_research_dir):
                    continue
                max_files = _facade_hook('MAX_PROMOTE_FILES', _io.MAX_PROMOTE_FILES)
                if len(candidates) >= max_files:
                    raise ResearchPathError(
                        f"Promotion exceeds maximum file count ({max_files})"
                    )
                try:
                    file_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
                except OSError as exc:
                    raise ResearchPathError(f"Cannot open source file {rel_posix}: {exc}") from exc
                try:
                    info = os.fstat(file_fd)
                    if not stat.S_ISREG(info.st_mode):
                        raise ResearchPathError(f"Source entry is not a regular file: {rel_posix}")
                    max_file_bytes = _facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES)
                    if info.st_size > max_file_bytes:
                        raise ResearchPathError(f"Source file exceeds {max_file_bytes} bytes: {rel_posix}")
                    if total_bytes[0] + info.st_size > MAX_PROMOTE_TOTAL_BYTES:
                        raise ResearchPathError(
                            f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)"
                        )
                    chunks: list[bytes] = []
                    size = 0
                    with os.fdopen(file_fd, "rb", closefd=False) as stream:
                        for chunk in iter(lambda: stream.read(65536), b""):
                            size += len(chunk)
                            max_file_bytes = _facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES)
                            if size > max_file_bytes or total_bytes[0] + size > MAX_PROMOTE_TOTAL_BYTES:
                                raise ResearchPathError(f"Source file exceeded size cap during read: {rel_posix}")
                            chunks.append(chunk)
                    data = b"".join(chunks)
                    total_bytes[0] += size
                    default_rel = (
                        _strip_research_topic_prefix(rel_posix, strip_research_dir)
                        if strip_research_dir
                        else rel_posix
                    )
                    candidates.append(
                        _CandidateSource(
                            source=str(base_display.joinpath(*rel_next)),
                            default_rel=default_rel,
                            data=data,
                            sha256=hashlib.sha256(data).hexdigest(),
                            origin=origin,
                        )
                    )
                finally:
                    os.close(file_fd)

    _recurse(root_fd, rel_prefix_start)


def _walk_external_dir_nofollow(
    base_dir: Path,
    *,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
) -> None:
    """Open ``base_dir`` with ``O_DIRECTORY | O_NOFOLLOW`` and collect files safely."""
    try:
        root_fd = os.open(base_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError as exc:
        raise ResearchNotFoundError(f"Source directory not found: {base_dir}") from exc
    except OSError as exc:
        raise ResearchPathError(f"Refusing to open symlink or non-directory {base_dir}: {exc}") from exc
    try:
        _walk_dir_fd_nofollow(
            root_fd,
            base_dir,
            candidates=candidates,
            total_bytes=total_bytes,
            warnings=warnings,
            origin="external",
        )
    finally:
        os.close(root_fd)


def _strip_research_topic_prefix(rel_posix: str, research_dir: str) -> str:
    norm = rel_posix.lstrip("/")
    prefix = f"{research_dir}/"
    if norm.startswith(prefix) or norm.casefold().startswith(prefix.casefold()):
        rest = norm[len(prefix) :]
        parts = rest.split("/", 1)
        if len(parts) == 2 and parts[1]:
            return parts[1]
        return rest
    return norm


def _decode_text_variants_for_privacy(name: str, data: bytes) -> list[str]:
    """Decode text payloads (including UTF-16 BOM and text-ext files with NUL bytes) for privacy scanning."""
    if not data:
        return []
    raw_text: str | None = None
    if data.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        raw_text = data.decode("utf-16", errors="replace")
    elif data.startswith((codecs.BOM_UTF32_LE, codecs.BOM_UTF32_BE)):
        raw_text = data.decode("utf-32", errors="replace")
    elif Path(name).suffix.lower() in _io._TEXT_EXTS:
        raw_text = data.decode("utf-8", errors="replace")
    else:
        sample = data[:8192]
        if b"\x00" in sample:
            return []
        try:
            codecs.getincrementaldecoder("utf-8")().decode(sample, final=False)
        except UnicodeDecodeError:
            return []
        raw_text = data.decode("utf-8", errors="replace")
    if "\x00" not in raw_text:
        return [raw_text]
    return [raw_text.replace("\x00", " "), raw_text.replace("\x00", "")]


def _collect_run_notes(ledger: Any, run_id: str, task_id: str = "") -> list[dict[str, Any]]:
    notes: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    query_all = getattr(ledger, "_all", None)
    if callable(query_all):
        try:
            if task_id:
                rows = query_all(
                    "SELECT note_id, run_id, task_id, attempt_id, author, content, path, created_at "
                    "FROM notes WHERE run_id = ? AND task_id = ? ORDER BY rowid",
                    (run_id, task_id),
                )
            else:
                rows = query_all(
                    "SELECT note_id, run_id, task_id, attempt_id, author, content, path, created_at "
                    "FROM notes WHERE run_id = ? ORDER BY rowid",
                    (run_id,),
                )
            for row in rows:
                rec = dict(row)
                nid = str(rec.get("note_id") or "")
                if nid:
                    seen_ids.add(nid)
                notes.append(rec)
        except Exception:
            pass
    if not notes and hasattr(ledger, "list_events"):
        try:
            events = ledger.list_events(
                run_id,
                event_types=["note.added"],
                task_id=(task_id or None),
                limit=500,
            )
            for ev in events:
                payload = ev.payload if isinstance(ev.payload, dict) else {}
                nid = str(payload.get("note_id") or ev.event_id)
                if nid in seen_ids:
                    continue
                seen_ids.add(nid)
                content = str(payload.get("content") or payload.get("text") or "")
                path_str = str(ev.payload_ref or payload.get("path") or "")
                if not content and path_str:
                    p = Path(path_str)
                    try:
                        content = _read_external_regular_nofollow(p, max_bytes=MAX_TEXT_READ_BYTES).decode(
                            "utf-8", errors="replace",
                        )
                    except ResearchError:
                        content = ""
                if content:
                    notes.append({
                        "note_id": nid,
                        "task_id": ev.task_id,
                        "attempt_id": ev.attempt_id,
                        "author": ev.actor,
                        "content": content,
                        "path": path_str,
                        "created_at": ev.ts,
                    })
        except Exception:
            pass
    return notes


def _collect_from_worktree(
    worktree_path: Path,
    *,
    research_dir: str,
    worktree_paths: Sequence[str],
    include_ignored: bool,
    base_sha: str,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
) -> None:
    raw_wt = worktree_path.expanduser()
    if raw_wt.is_symlink():
        raise ResearchPathError(f"Refusing to promote from symbolic link worktree: {worktree_path}")
    if not raw_wt.exists():
        raise ResearchNotFoundError(f"Worktree directory not found: {worktree_path}")
    if not raw_wt.is_dir():
        raise ResearchPathError(f"Worktree path is not a directory: {worktree_path}")
    wt = raw_wt.resolve()

    rel_targets: list[str] = []
    if worktree_paths:
        for raw_rel in worktree_paths:
            parts = _io._validate_worktree_rel_path(raw_rel)
            rel_posix = "/".join(parts)
            if _index.is_root_index_rel(rel_posix, research_dir):
                raise ResearchPathError(f"Refusing to promote generated root index: {rel_posix}")
            if _io._is_sensitive_source_path(rel_posix):
                raise ResearchPathError(f"Refusing to promote sensitive worktree path: {rel_posix}")
            try:
                parent_fd = _io._open_dir_chain_nofollow(wt, parts[:-1])
            except FileNotFoundError as exc:
                raise ResearchNotFoundError(f"Worktree path not found: {rel_posix}") from exc
            try:
                try:
                    st = os.lstat(parts[-1], dir_fd=parent_fd)
                except FileNotFoundError as exc:
                    raise ResearchNotFoundError(f"Worktree path not found: {rel_posix}") from exc
                if stat.S_ISLNK(st.st_mode):
                    raise ResearchPathError(f"Refusing to promote symlink from worktree: {rel_posix}")
                if stat.S_ISDIR(st.st_mode):
                    try:
                        sub_fd = os.open(
                            parts[-1], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd,
                        )
                    except OSError as exc:
                        raise ResearchPathError(f"Cannot open worktree subdirectory {rel_posix}: {exc}") from exc
                    try:
                        _walk_dir_fd_nofollow(
                            sub_fd,
                            wt,
                            candidates=candidates,
                            total_bytes=total_bytes,
                            warnings=warnings,
                            origin="worktree",
                            rel_prefix_start=parts,
                            strip_research_dir=research_dir,
                        )
                    finally:
                        os.close(sub_fd)
                elif stat.S_ISREG(st.st_mode):
                    rel_targets.append(rel_posix)
                else:
                    raise ResearchPathError(f"Unsupported worktree entry type: {rel_posix}")
            finally:
                os.close(parent_fd)
    else:
        disc = _facade_hook('discover_worktree_research', _discover_worktree_research)(
            wt, research_dir=research_dir, base_sha=base_sha,
        )
        seen: set[str] = set()
        buckets = ("committed_new", "dirty_tracked", "untracked", *(("ignored",) if include_ignored else ()))
        for bucket in buckets:
            for rel in disc.get(bucket, ()):
                if _index.is_root_index_rel(rel, disc["research_dir"]):
                    continue
                if rel not in seen:
                    seen.add(rel)
                    rel_targets.append(rel)
        if not rel_targets:
            status_args = [
                "--no-optional-locks", "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all",
            ]
            if include_ignored:
                status_args.append("--ignored")
            res = _facade_hook('_run_git', _io._run_git)(wt, *status_args)
            if res.returncode == 0 and res.stdout:
                for entry in res.stdout.split("\0"):
                    if len(entry) < 4:
                        continue
                    code = entry[:2]
                    rel = entry[3:].lstrip("/")
                    if rel.startswith(".hflow/") or _index.is_root_index_rel(rel, research_dir):
                        continue
                    if rel.endswith("/"):
                        if code == "!!" and include_ignored:
                            dir_parts = tuple(p for p in rel.strip("/").split("/") if p)
                            if dir_parts and not _io._is_sensitive_source_path(rel):
                                try:
                                    walk_files = _facade_hook(
                                        '_walk_contained_rel_files_nofollow', _io._walk_contained_rel_files_nofollow,
                                    )
                                    for sub in walk_files(wt, dir_parts, skip_hidden=False):
                                        full_sub = f"{'/'.join(dir_parts)}/{sub}"
                                        if (
                                            full_sub.lower().endswith(".md")
                                            and not _index.is_root_index_rel(full_sub, research_dir)
                                            and full_sub not in seen
                                        ):
                                            seen.add(full_sub)
                                            rel_targets.append(full_sub)
                                except ResearchPathError:
                                    pass
                        continue
                    if not rel.lower().endswith(".md"):
                        continue
                    if rel not in seen:
                        seen.add(rel)
                        rel_targets.append(rel)

    for rel in rel_targets:
        if _io._is_sensitive_source_path(rel):
            raise ResearchPathError(f"Refusing to promote sensitive worktree path: {rel}")
        max_files = _facade_hook('MAX_PROMOTE_FILES', _io.MAX_PROMOTE_FILES)
        if len(candidates) >= max_files:
            raise ResearchPathError(f"Promotion exceeds maximum file count ({max_files})")
        parts = tuple(p for p in rel.split("/") if p)
        try:
            data = _facade_hook('read_regular_contained', _io.read_regular_contained)(
                wt, parts,
                max_bytes=_facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES),
                allow_literal_backslash=True,
            )
        except FileNotFoundError:
            warnings.append(f"Skipped missing worktree file: {rel}")
            continue
        if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
            raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
        total_bytes[0] += len(data)
        default_rel = _strip_research_topic_prefix(rel, research_dir)
        candidates.append(
            _CandidateSource(
                source=str(wt.joinpath(*parts)),
                default_rel=default_rel,
                data=data,
                sha256=hashlib.sha256(data).hexdigest(),
                origin="worktree",
            )
        )


def _route_destination_rel(default_rel: str, *, target_name: str, assets_subdir: bool) -> str:
    if target_name:
        parts = _io._validate_topic_subpath(target_name, allow_nested=True, forbid_summary=False)
        cleaned = "/".join(parts)
        if cleaned.casefold() == SUMMARY_FILENAME.casefold():
            return SUMMARY_FILENAME
        if assets_subdir and len(parts) == 1 and Path(cleaned).suffix.lower() in _io._ASSETS_MEDIA_EXTS:
            return f"assets/{cleaned}"
        return cleaned
    parts = _io._validate_topic_subpath(default_rel, allow_nested=True, forbid_summary=False)
    cleaned = "/".join(parts)
    if cleaned.casefold() == SUMMARY_FILENAME.casefold():
        return SUMMARY_FILENAME
    if (
        assets_subdir
        and parts[0].lower() != "assets"
        and Path(cleaned).suffix.lower() in _io._ASSETS_MEDIA_EXTS
    ):
        return f"assets/{parts[-1]}"
    return cleaned


def _next_renamed_rel(
    workspace_root: Path,
    topic_parts: tuple[str, ...],
    dest_rel: str,
    reserved: set[str],
    reserved_cf: set[str] | None = None,
) -> str:
    dest_path = Path(dest_rel)
    parent_str = dest_path.parent.as_posix()
    prefix = "" if parent_str in ("", ".") else f"{parent_str}/"
    stem = dest_path.stem
    suffix = dest_path.suffix
    taken_cf = {item.casefold() for item in reserved}
    if reserved_cf:
        taken_cf.update(reserved_cf)
    counter = 2
    while True:
        candidate = f"{prefix}{stem}-{counter}{suffix}"
        cand_parts = (*topic_parts, *candidate.split("/"))
        exists, _ = _facade_hook('_lstat_contained_exists', _io._lstat_contained_exists)(workspace_root, cand_parts)
        if candidate not in reserved and candidate.casefold() not in taken_cf and not exists:
            return candidate
        counter += 1


def promote_research(
    repo_path: str | Path,
    *,
    topic_ref: str,
    create_topic: bool = False,
    title: str = "",
    date: str = "",
    from_run: str = "",
    artifact_id: str = "",
    task_id: str = "",
    kind: str = "",
    include_notes: bool = False,
    from_worktree: str | Path | None = None,
    worktree_paths: Sequence[str] = (),
    include_ignored: bool = False,
    from_paths: Sequence[str | Path] = (),
    target_name: str = "",
    assets_subdir: bool = True,
    on_conflict: str = "fail",
    privacy_check: str = "",
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    ledger: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Promote research files from a run, isolated worktree, or external paths into a project topic."""
    if on_conflict not in ("fail", "overwrite", "rename"):
        raise ResearchError(f"Invalid on_conflict mode {on_conflict!r}; expected fail, overwrite, or rename")

    has_source = bool(from_run.strip() or from_worktree is not None or list(from_paths))
    if not has_source:
        raise ResearchError("At least one source is required (--from-run, --from-worktree, or --from)")

    environ = os.environ if env is None else env
    eff_home = _io._effective_home(home, environ)
    resolution = _io.resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=eff_home,
        env=environ,
        strict_config=True,
    )
    eff_privacy = (
        privacy_check.strip().lower()
        if isinstance(privacy_check, str) and privacy_check.strip()
        else str(resolution.effective_policy.get("privacy_check") or _io.DEFAULT_RESEARCH_PRIVACY_CHECK)
    )
    if eff_privacy not in _io.RESEARCH_PRIVACY_MODES:
        raise ResearchError(
            f"Invalid privacy_check mode {eff_privacy!r}; expected one of: {', '.join(_io.RESEARCH_PRIVACY_MODES)}"
        )

    topics, scan_warnings = _index._scan_topics(resolution)
    warnings: list[str] = list(scan_warnings)

    topic_created, existing_topic, topic_id, topic_date, topic_slug = _resolve_promotion_topic(
        resolution, topics, topic_ref, create_topic=create_topic, date=date, title=title,
    )

    research_parts = tuple(resolution.relative_dir.split("/"))
    topic_parts = (*research_parts, topic_id)
    _io.verify_contained_dir_nofollow(resolution.workspace_root, topic_parts)

    candidates: list[_CandidateSource] = []
    total_bytes = [0]
    active_ledger = ledger

    run_id_clean = from_run.strip()
    if run_id_clean:
        active_ledger = _collect_from_run(
            resolution, run_id_clean, active_ledger, eff_home=eff_home, task_id=task_id,
            artifact_id=artifact_id, kind=kind, include_notes=include_notes, include_ignored=include_ignored,
            candidates=candidates, total_bytes=total_bytes, warnings=warnings,
        )

    # Source 2: --from-worktree
    if from_worktree is not None:
        wt_base_sha = ""
        if not worktree_paths:
            wt_p = Path(from_worktree).expanduser()
            repo_head = _io._git_head_sha(resolution.workspace_root)
            if repo_head and wt_p.is_dir() and not wt_p.is_symlink():
                wt_res = wt_p.resolve()
                mb = _facade_hook('_run_git', _io._run_git)(wt_res, "merge-base", repo_head, "HEAD")
                if mb.returncode == 0 and mb.stdout.strip():
                    wt_base_sha = mb.stdout.strip()
                else:
                    cat = _facade_hook('_run_git', _io._run_git)(wt_res, "cat-file", "-e", f"{repo_head}^{{commit}}")
                    if cat.returncode == 0:
                        wt_base_sha = repo_head
        _collect_from_worktree(
            Path(from_worktree),
            research_dir=resolution.relative_dir,
            worktree_paths=worktree_paths,
            include_ignored=include_ignored,
            base_sha=wt_base_sha,
            candidates=candidates,
            total_bytes=total_bytes,
            warnings=warnings,
        )

    _collect_from_paths(
        from_paths, candidates=candidates, total_bytes=total_bytes, warnings=warnings,
    )

    if target_name.strip() and len(candidates) > 1:
        raise ResearchError("--as / target_name can only be used when promoting a single file")

    if not candidates:
        return {
            "ok": True,
            "action": "promote",
            "dry_run": dry_run,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "topic_id": topic_id,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "topic_created": False,
            "privacy_check": eff_privacy,
            "items": [],
            "index_updated": False,
            "event_id": "",
            "warnings": [*warnings, "No matching research files found to promote."],
        }

    selftest_mod, item_violations = _check_candidate_privacy(candidates, eff_privacy, warnings)

    # Phase 2 & 3: Serialize planning, conflict checks, atomic writes, and index sync per repo
    repo_lock = _facade_hook('_research_repo_lock', _io._research_repo_lock)
    with repo_lock(resolution.workspace_root, eff_home=eff_home, acquire_file_lock=not dry_run):
        if not dry_run:
            # Refresh topic list under the repo lock so concurrent topic creations are visible.
            topics, _ = _index._scan_topics(resolution)
            if topic_created:
                existing_match = next(
                    (t for t in topics if t.topic_id.casefold() == topic_id.casefold()),
                    None,
                )
                if existing_match is not None:
                    existing_topic = existing_match
                    topic_id = existing_match.topic_id
                    topic_parts = (*research_parts, topic_id)
                    topic_created = False
                else:
                    dir_exists, _ = _facade_hook('_lstat_contained_exists', _io._lstat_contained_exists)(
                        resolution.workspace_root, topic_parts,
                    )
                    topic_created = not dir_exists
        return _execute_promote_phases_2_and_3(
            resolution=resolution,
            topics=topics,
            warnings=warnings,
            topic_created=topic_created,
            existing_topic=existing_topic,
            topic_id=topic_id,
            topic_date=topic_date,
            topic_slug=topic_slug,
            research_parts=research_parts,
            topic_parts=topic_parts,
            candidates=candidates,
            item_violations=item_violations,
            selftest_mod=selftest_mod,
            eff_privacy=eff_privacy,
            eff_home=eff_home,
            environ=environ,
            spec_policy=spec_policy,
            active_ledger=active_ledger,
            run_id_clean=run_id_clean,
            title=title,
            target_name=target_name,
            assets_subdir=assets_subdir,
            on_conflict=on_conflict,
            dry_run=dry_run,
        )


def _resolve_promotion_topic(
    resolution: ResearchRootResolution,
    topics: list[TopicRecord],
    topic_ref: str,
    *,
    create_topic: bool,
    date: str,
    title: str,
) -> tuple[bool, TopicRecord | None, str, str, str]:
    """Resolve an existing topic or choose the identity of a new one."""
    topic_created = False
    existing_topic: TopicRecord | None = None
    try:
        existing_topic = _index._find_topic(topics, topic_ref)
        topic_id = existing_topic.topic_id
        topic_date = existing_topic.date
        topic_slug = existing_topic.slug
    except ResearchNotFoundError:
        if not create_topic:
            raise ResearchNotFoundError(
                f"Research topic not found: {topic_ref!r} (pass --create to initialize it)"
            )
        ref_clean = str(topic_ref or "").strip()
        date_match = _io._DATE_PREFIX_RE.fullmatch(ref_clean)
        if date_match:
            try:
                prefix_date = _index._validate_iso_date(date_match.group(1))
                topic_date = _index._validate_iso_date(date) if date.strip() else prefix_date
                topic_slug = _index.normalize_slug(date_match.group(2), allow_hash_fallback=bool(title))
            except ResearchError:
                topic_date = _index._validate_iso_date(date)
                topic_slug = _index.normalize_slug(ref_clean, allow_hash_fallback=bool(title))
        else:
            topic_date = _index._validate_iso_date(date)
            topic_slug = _index.normalize_slug(ref_clean, allow_hash_fallback=bool(title))
        topic_id = f"{topic_date}-{topic_slug}"
        existing_match = next(
            (t for t in topics if t.topic_id.casefold() == topic_id.casefold()),
            None,
        )
        if existing_match is not None:
            existing_topic = existing_match
            topic_id = existing_match.topic_id
            topic_date = existing_match.date or topic_date
            topic_slug = existing_match.slug or topic_slug
            topic_created = False
        else:
            dir_exists, _ = _facade_hook('_lstat_contained_exists', _io._lstat_contained_exists)(
                resolution.workspace_root, (*tuple(resolution.relative_dir.split("/")), topic_id),
            )
            topic_created = not dir_exists
    return topic_created, existing_topic, topic_id, topic_date, topic_slug


def _collect_from_run(
    resolution: ResearchRootResolution,
    run_id_clean: str,
    active_ledger: Any,
    *,
    eff_home: Path | None,
    task_id: str,
    artifact_id: str,
    kind: str,
    include_notes: bool,
    include_ignored: bool,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
) -> Any:
    """Collect selected artifacts, notes, and local worktree files using a read-only ledger."""
    if active_ledger is None:
        if __package__:
            from . import ledger as ledger_mod
        else:
            from hflow import ledger as ledger_mod

        db_path = (eff_home / "ledger.db") if eff_home is not None else ledger_mod.default_ledger_path()
        if not db_path.is_file():
            raise ResearchNotFoundError(f"Ledger database not found for run {run_id_clean}: {db_path}")
        active_ledger = ledger_mod.Ledger(db_path=db_path, read_only=True)
    run_rec = active_ledger.get_run(run_id_clean)
    if run_rec is None:
        raise ResearchNotFoundError(f"Unknown run: {run_id_clean}")

    manifests = active_ledger.list_manifests(run_id_clean, task_id=(task_id.strip() or None))
    seen_uris: set[str] = set()
    for manifest in manifests:
        if artifact_id.strip() and manifest.manifest_id != artifact_id.strip():
            continue
        for entry in manifest.entries:
            if kind.strip():
                if entry.kind != kind.strip():
                    continue
            elif not artifact_id.strip():
                if entry.kind not in RESEARCH_ARTIFACT_KINDS and (
                    entry.kind.startswith(_io._NON_RESEARCH_UI_PREFIX) or entry.kind in _io._NON_RESEARCH_AUTO_KINDS
                ):
                    continue
            uri = str(entry.uri or "").strip()
            if not uri or uri in seen_uris:
                continue
            seen_uris.add(uri)
            src_path = Path(uri)
            if _io._is_sensitive_source_path(src_path.name):
                raise ResearchPathError(f"Refusing to promote sensitive artifact: {src_path.name}")
            max_files = _facade_hook('MAX_PROMOTE_FILES', _io.MAX_PROMOTE_FILES)
            if len(candidates) >= max_files:
                raise ResearchPathError(f"Promotion exceeds maximum file count ({max_files})")
            try:
                data = _read_external_regular_nofollow(
                    src_path, max_bytes=_facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES),
                )
            except ResearchNotFoundError:
                warnings.append(f"Skipped missing artifact file: {uri}")
                continue
            if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
            total_bytes[0] += len(data)
            candidates.append(
                _CandidateSource(
                    source=uri,
                    default_rel=src_path.name,
                    data=data,
                    sha256=hashlib.sha256(data).hexdigest(),
                    origin="artifact",
                )
            )

    if include_notes:
        for note in _collect_run_notes(active_ledger, run_id_clean, task_id=task_id.strip()):
            content = str(note.get("content") or "").strip()
            if not content:
                continue
            max_files = _facade_hook('MAX_PROMOTE_FILES', _io.MAX_PROMOTE_FILES)
            if len(candidates) >= max_files:
                raise ResearchPathError(f"Promotion exceeds maximum file count ({max_files})")
            nid = str(note.get("note_id") or "note")
            ntask = str(note.get("task_id") or "").strip()
            safe_name = f"note-{ntask}-{nid}.md" if ntask else f"{nid}.md"
            safe_name = re.sub(r"[^A-Za-z0-9._-]+", "-", safe_name)
            data = (content + "\n").encode("utf-8")
            if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
            total_bytes[0] += len(data)
            candidates.append(
                _CandidateSource(
                    source=str(note.get("path") or f"note:{nid}"),
                    default_rel=safe_name,
                    data=data,
                    sha256=hashlib.sha256(data).hexdigest(),
                    origin="note",
                )
            )

    # Surviving local attempt worktrees (only when neither --artifact nor --kind restricts selection)
    if not artifact_id.strip() and not kind.strip():
        run_base_sha = str(run_rec.get("base_sha") or "")
        seen_wts: set[Path] = {resolution.workspace_root}
        try:
            attempts = active_ledger.list_attempts(run_id_clean, task_id=(task_id.strip() or None))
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
                disc = _facade_hook('discover_worktree_research', _discover_worktree_research)(
                    wt_resolved, research_dir=resolution.relative_dir, base_sha=run_base_sha,
                )
            except ResearchError as exc:
                warnings.append(f"Skipped attempt worktree {wt_resolved.name}: {exc}")
                continue
            wt_files = list(dict.fromkeys([
                *disc["committed_new"],
                *disc["dirty_tracked"],
                *disc["untracked"],
                *(disc["ignored"] if include_ignored else ()),
            ]))
            for rel in wt_files:
                if _index.is_root_index_rel(rel, disc["research_dir"]):
                    continue
                if _io._is_sensitive_source_path(rel):
                    raise ResearchPathError(f"Refusing to promote sensitive worktree file: {rel}")
                max_files = _facade_hook('MAX_PROMOTE_FILES', _io.MAX_PROMOTE_FILES)
                if len(candidates) >= max_files:
                    raise ResearchPathError(f"Promotion exceeds maximum file count ({max_files})")
                try:
                    data = _facade_hook('read_regular_contained', _io.read_regular_contained)(
                        wt_resolved,
                        tuple(p for p in rel.split("/") if p),
                        max_bytes=_facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES),
                        allow_literal_backslash=True,
                    )
                except (FileNotFoundError, ResearchPathError) as exc:
                    warnings.append(f"Skipped attempt worktree file {rel}: {exc}")
                    continue
                if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                    raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
                total_bytes[0] += len(data)
                candidates.append(
                    _CandidateSource(
                        source=str(wt_resolved / rel),
                        default_rel=_strip_research_topic_prefix(rel, resolution.relative_dir),
                        data=data,
                        sha256=hashlib.sha256(data).hexdigest(),
                        origin="worktree",
                    )
                )
    return active_ledger


def _collect_from_paths(
    from_paths: Sequence[str | Path],
    *,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
) -> None:
    """Validate and collect external files and directories without following symlinks."""
    for raw_src in from_paths:
        src = Path(raw_src).expanduser()
        if "\0" in str(src):
            raise ResearchPathError(f"Invalid NUL byte in source path: {raw_src!r}")
        try:
            st = os.lstat(src)
        except FileNotFoundError as exc:
            raise ResearchNotFoundError(f"Source path not found: {raw_src}") from exc
        except OSError as exc:
            raise ResearchPathError(f"Cannot stat source path {raw_src}: {exc}") from exc
        if stat.S_ISLNK(st.st_mode):
            raise ResearchPathError(f"Refusing to promote symbolic link: {raw_src}")
        if stat.S_ISDIR(st.st_mode):
            if _io._is_sensitive_source_path(src.name):
                raise ResearchPathError(f"Refusing to promote sensitive directory: {src.name}")
            _walk_external_dir_nofollow(src, candidates=candidates, total_bytes=total_bytes, warnings=warnings)
        elif stat.S_ISREG(st.st_mode):
            if _io._is_sensitive_source_path(src.name):
                raise ResearchPathError(f"Refusing to promote sensitive file: {src.name}")
            max_files = _facade_hook('MAX_PROMOTE_FILES', _io.MAX_PROMOTE_FILES)
            if len(candidates) >= max_files:
                raise ResearchPathError(f"Promotion exceeds maximum file count ({max_files})")
            data = _read_external_regular_nofollow(
                src, max_bytes=_facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES),
            )
            if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
            total_bytes[0] += len(data)
            candidates.append(
                _CandidateSource(
                    source=str(src),
                    default_rel=src.name,
                    data=data,
                    sha256=hashlib.sha256(data).hexdigest(),
                    origin="external",
                )
            )
        else:
            raise ResearchPathError(f"Unsupported source file type: {raw_src}")


def _check_candidate_privacy(
    candidates: list[_CandidateSource],
    eff_privacy: str,
    warnings: list[str],
) -> tuple[Any, list[list[str]]]:
    """Check candidate text before entering destination planning or publication."""
    privacy_failures: list[dict[str, Any]] = []
    item_violations: list[list[str]] = []
    selftest_mod = None
    if eff_privacy in ("block", "warn"):
        if __package__:
            from . import selftest as selftest_mod
        else:
            from hflow import selftest as selftest_mod

    for cand in candidates:
        violations: list[str] = []
        if selftest_mod is not None:
            seen_v: set[str] = set()
            for decoded_text in _decode_text_variants_for_privacy(cand.default_rel, cand.data):
                for item in selftest_mod.assert_privacy_clean(
                    decoded_text, strict=True, allow_test_placeholders=False,
                ):
                    if item not in seen_v:
                        seen_v.add(item)
                        violations.append(item)
        item_violations.append(violations)
        if violations:
            if eff_privacy == "block":
                privacy_failures.append({"source": cand.source, "violations": violations})
            else:
                warnings.append(
                    f"Privacy warning in {cand.default_rel}: {', '.join(violations[:5])}"
                )

    if privacy_failures:
        detail = "; ".join(
            f"{entry['source']} ({', '.join(entry['violations'][:3])})"
            for entry in privacy_failures[:5]
        )
        raise ResearchPrivacyError(
            f"Privacy check blocked promotion of {len(privacy_failures)} file(s): {detail}",
            violations=privacy_failures,
        )
    return selftest_mod, item_violations


def _execute_promote_phases_2_and_3(
    *,
    resolution: ResearchRootResolution,
    topics: list[TopicRecord],
    warnings: list[str],
    topic_created: bool,
    existing_topic: TopicRecord | None,
    topic_id: str,
    topic_date: str,
    topic_slug: str,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    candidates: list[_CandidateSource],
    item_violations: list[list[str]],
    selftest_mod: Any,
    eff_privacy: str,
    eff_home: Path | None,
    environ: Mapping[str, str],
    spec_policy: Any,
    active_ledger: Any,
    run_id_clean: str,
    title: str,
    target_name: str,
    assets_subdir: bool,
    on_conflict: str,
    dry_run: bool,
) -> dict[str, Any]:
    destinations = _plan_promotion_destinations(
        resolution, topic_parts, candidates, item_violations,
        topic_id=topic_id, topic_created=topic_created, topic_slug=topic_slug, existing_topic=existing_topic,
        title=title, target_name=target_name, assets_subdir=assets_subdir, on_conflict=on_conflict, dry_run=dry_run,
    )

    metadata = _prepare_promotion_metadata(
        resolution, research_parts, topic_parts, topics, destinations,
        topic_id=topic_id, topic_date=topic_date, topic_slug=topic_slug, topic_created=topic_created,
        existing_topic=existing_topic, title=title, run_id_clean=run_id_clean,
        selftest_mod=selftest_mod, eff_privacy=eff_privacy, warnings=warnings,
    )

    promotion_payloads = _plan_promotion_events(
        resolution, topic_id, run_id_clean, destinations.items,
    )

    if dry_run:
        any_mutation = topic_created or any(
            not plan.superseded and plan.status != "unchanged" for plan in destinations.writes
        )
        return {
            "ok": True,
            "action": "promote",
            "dry_run": True,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "topic_id": topic_id,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "topic_created": topic_created,
            "privacy_check": eff_privacy,
            "items": destinations.items,
            "index_updated": any_mutation,
            "event_id": "",
            "warnings": warnings,
        }

    event_ids = _publish_promotion(
        resolution, research_parts, topic_parts, destinations, metadata, promotion_payloads,
        topic_id=topic_id, topic_created=topic_created, run_id_clean=run_id_clean,
        active_ledger=active_ledger, eff_home=eff_home, on_conflict=on_conflict,
    )

    index_res = _facade_hook('sync_index', _index.sync_index)(
        resolution.workspace_root,
        dry_run=False,
        cli_research_dir=resolution.relative_dir,
        spec_policy=spec_policy,
        home=eff_home,
        env=environ,
    )

    return {
        "ok": True,
        "action": "promote",
        "dry_run": False,
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "topic_id": topic_id,
        "topic_path": f"{resolution.relative_dir}/{topic_id}",
        "topic_created": topic_created,
        "privacy_check": eff_privacy,
        "items": destinations.items,
        "index_updated": bool(index_res.get("updated", False)),
        "event_id": event_ids[0] if event_ids else "",
        "event_ids": event_ids,
        "warnings": [*warnings, *index_res.get("warnings", [])],
    }



@dataclass
class _PlannedWrite:
    dest_rel: str
    cand: _CandidateSource
    status: str
    violations: list[str]
    superseded: bool = False


@dataclass
class _PromotionDestinations:
    writes: list[_PlannedWrite]
    disk_docs: list[str]
    disk_shas: dict[str, str | None]
    items: list[dict[str, Any]]


def _plan_promotion_destinations(
    resolution: ResearchRootResolution,
    topic_parts: tuple[str, ...],
    candidates: list[_CandidateSource],
    item_violations: list[list[str]],
    *,
    topic_id: str,
    topic_created: bool,
    topic_slug: str,
    existing_topic: TopicRecord | None,
    title: str,
    target_name: str,
    assets_subdir: bool,
    on_conflict: str,
    dry_run: bool,
) -> _PromotionDestinations:
    """Plan destination writes, preserving idempotent and superseded entries."""
    planned_writes: list[_PlannedWrite] = []
    reserved_dests: dict[str, str] = {}
    reserved_dest_names: dict[str, str] = {}
    disk_shas: dict[str, str | None] = {}
    active_by_dest: dict[str, list[int]] = {}

    existing_disk_docs = (
        _index._list_topic_documents_nofollow(resolution.workspace_root, topic_parts, [])
        if not topic_created
        else []
    )
    existing_disk_all = (
        _facade_hook('_walk_contained_rel_files_nofollow', _io._walk_contained_rel_files_nofollow)(
            resolution.workspace_root.resolve(),
            topic_parts,
            skip_hidden=False,
            exclude_top_names=frozenset(),
        )
        if not topic_created
        else []
    )
    existing_disk_cf: dict[str, str] = {}
    for doc in existing_disk_all:
        key = doc.casefold()
        if key not in existing_disk_cf or doc == SUMMARY_FILENAME:
            existing_disk_cf[key] = doc

    disk_bytes_by_key: dict[str, bytes | None] = {}
    _auto_summary_fm_keys = frozenset({
        "schema_version", "topic_id", "title", "date", "status",
        "summary", "run_ids", "base_sha", "documents", "updated_at",
    })
    _auto_rewritten_summary_keys = frozenset({
        "topic_id", "documents", "updated_at", "run_ids", "base_sha", "schema_version",
    })

    def _norm_summary_body(text: str) -> str:
        return text.replace("\r\n", "\n").replace("\r", "\n").strip("\n").lstrip("\ufeff").strip("\n")

    def _summary_matches_promoted_disk(existing_raw: bytes | None, cand_raw: bytes) -> bool:
        if existing_raw is None or len(existing_raw) > MAX_TEXT_READ_BYTES:
            return False
        try:
            disk_text = existing_raw.decode("utf-8")
            cand_text = cand_raw.decode("utf-8")
        except UnicodeDecodeError:
            return False
        disk_fm, disk_body = _index.parse_frontmatter(disk_text)
        cand_fm, cand_body = _index.parse_frontmatter(cand_text)
        if not disk_fm:
            return False
        if set(disk_fm.keys()) - _auto_summary_fm_keys - set(cand_fm.keys()):
            return False
        cand_body_norm = _norm_summary_body(cand_body)
        disk_body_norm = _norm_summary_body(disk_body)
        if cand_body_norm.strip():
            if disk_body_norm != cand_body_norm:
                return False
        else:
            expected_title = _index._clean_single_line(
                title
                or _index._scalar_str(cand_fm.get("title"))
                or (existing_topic.title if existing_topic else topic_slug.replace("-", " ").title()),
                max_len=160,
            )
            expected_stub = _norm_summary_body(
                f"# {expected_title}\n\n"
                "<!-- Summarize key findings, decisions, and references here. -->"
            )
            if disk_body_norm != expected_stub:
                return False
        if cand_fm:
            for key, val in cand_fm.items():
                if key in _auto_rewritten_summary_keys:
                    continue
                if disk_fm.get(key) != val:
                    return False
            return True
        return (
            not _index._scalar_str(disk_fm.get("summary"))
            and (_index._scalar_str(disk_fm.get("status")).lower() or "active") == "active"
        )

    for cand, violations in zip(candidates, item_violations):
        dest_rel = _route_destination_rel(
            cand.default_rel, target_name=target_name.strip(), assets_subdir=assets_subdir,
        )
        dest_key = dest_rel.casefold()
        disk_rel = existing_disk_cf.get(dest_key, dest_rel)
        dest_parts = (*topic_parts, *disk_rel.split("/"))
        dest_repo_rel = f"{resolution.relative_dir}/{topic_id}/{dest_rel}"

        if dest_key not in disk_shas:
            try:
                existing_bytes = _facade_hook('read_regular_contained', _io.read_regular_contained)(
                    resolution.workspace_root, dest_parts,
                    max_bytes=_facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES),
                )
                disk_bytes_by_key[dest_key] = existing_bytes
                disk_shas[dest_key] = hashlib.sha256(existing_bytes).hexdigest()
            except FileNotFoundError:
                disk_bytes_by_key[dest_key] = None
                disk_shas[dest_key] = None
            except ResearchPathError:
                # Allow --overwrite recovery when an existing destination regular file exceeds
                # MAX_RESEARCH_FILE_BYTES (100 MiB); symlinks/special files still raise.
                try:
                    d_fd, d_info = _facade_hook('open_regular_contained_nofollow', _io.open_regular_contained_nofollow)(
                        resolution.workspace_root, dest_parts,
                    )
                    os.close(d_fd)
                except FileNotFoundError:
                    disk_bytes_by_key[dest_key] = None
                    disk_shas[dest_key] = None
                else:
                    if d_info.st_size > _facade_hook('MAX_RESEARCH_FILE_BYTES', _io.MAX_RESEARCH_FILE_BYTES):
                        disk_bytes_by_key[dest_key] = None
                        disk_shas[dest_key] = f"oversized:{d_info.st_size}"
                    else:
                        raise

        existing_sha = reserved_dests[dest_key] if dest_key in reserved_dests else disk_shas[dest_key]
        idx = len(planned_writes)

        if existing_sha is not None:
            # Never allow promoting a run artifact onto its own storage inode (e.g. project-local
            # HFLOW_HOME overlapping the research destination), which would let prune unlink the only copy.
            if cand.origin == "artifact" and cand.source:
                try:
                    src_st = os.lstat(Path(cand.source))
                    dst_st = os.lstat(resolution.workspace_root.joinpath(*topic_parts, *disk_rel.split("/")))
                    if (src_st.st_dev, src_st.st_ino) == (dst_st.st_dev, dst_st.st_ino):
                        raise ResearchPathError(
                            f"Refusing to promote run artifact onto its own storage path: {dest_repo_rel}"
                        )
                except OSError:
                    pass
            is_idempotent_summary = (
                dest_key == SUMMARY_FILENAME.casefold()
                and dest_key not in reserved_dests
                and disk_rel == SUMMARY_FILENAME
                and _summary_matches_promoted_disk(disk_bytes_by_key.get(dest_key), cand.data)
            )
            if existing_sha == cand.sha256 or is_idempotent_summary:
                dest_rel = reserved_dest_names.get(dest_key, disk_rel)
                status = "unchanged"
                active_by_dest.setdefault(dest_key, []).append(idx)
            elif on_conflict == "fail":
                raise ResearchConflictError(
                    f"Destination file already exists with different content: {dest_repo_rel} "
                    "(use --overwrite or --rename-on-conflict)"
                )
            elif on_conflict == "overwrite":
                for prev_idx in active_by_dest.get(dest_key, ()):
                    planned_writes[prev_idx].status = "superseded"
                    planned_writes[prev_idx].superseded = True
                if dest_key in existing_disk_cf and dest_key != SUMMARY_FILENAME.casefold():
                    # Reuse the existing on-disk casing so overwrite replaces one file on case-sensitive FS too.
                    dest_rel = existing_disk_cf[dest_key]
                active_by_dest[dest_key] = [idx]
                status = "would_overwrite" if dry_run else "overwritten"
            else:
                dest_rel = _next_renamed_rel(
                    resolution.workspace_root,
                    topic_parts,
                    dest_rel,
                    set(reserved_dest_names.values()),
                    reserved_cf=set(reserved_dests.keys()) | set(existing_disk_cf.keys()),
                )
                dest_key = dest_rel.casefold()
                disk_shas.setdefault(dest_key, None)
                status = "would_create" if dry_run else "renamed"
                active_by_dest.setdefault(dest_key, []).append(idx)
        else:
            status = "would_create" if dry_run else "created"
            active_by_dest.setdefault(dest_key, []).append(idx)

        reserved_dests[dest_key] = cand.sha256
        reserved_dest_names[dest_key] = dest_rel
        planned_writes.append(_PlannedWrite(dest_rel, cand, status, violations, superseded=False))

    items_out = [
        {
            "source": plan.cand.source,
            "origin": plan.cand.origin,
            "dest": f"{resolution.relative_dir}/{topic_id}/{plan.dest_rel}",
            "sha256": plan.cand.sha256,
            "size_bytes": len(plan.cand.data),
            "status": plan.status,
            "superseded": plan.superseded,
            "surviving": not plan.superseded,
            "privacy_violations": plan.violations,
        }
        for plan in planned_writes
    ]
    return _PromotionDestinations(planned_writes, existing_disk_docs, disk_shas, items_out)


@dataclass
class _PromotionMetadata:
    summary_content: str | None
    summary_exists: bool
    index_leaf: str
    existing_index: str | None
    index_block: str


def _prepare_promotion_metadata(
    resolution: ResearchRootResolution,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    topics: list[TopicRecord],
    destinations: _PromotionDestinations,
    *,
    topic_id: str,
    topic_date: str,
    topic_slug: str,
    topic_created: bool,
    existing_topic: TopicRecord | None,
    title: str,
    run_id_clean: str,
    selftest_mod: Any,
    eff_privacy: str,
    warnings: list[str],
) -> _PromotionMetadata:
    """Render the prospective summary and index and check both before publication."""
    summary_parts = (*topic_parts, SUMMARY_FILENAME)
    has_sum_on_disk = False
    existing_summary_oversized = False
    raw_summary_disk_bytes = b""
    raw_summary_disk = ""
    if not topic_created:
        try:
            raw_summary_disk_bytes = _facade_hook('read_regular_contained', _io.read_regular_contained)(
                resolution.workspace_root, summary_parts,
            )
            raw_summary_disk = raw_summary_disk_bytes.decode("utf-8", errors="replace")
            has_sum_on_disk = True
        except FileNotFoundError:
            has_sum_on_disk = False
        except ResearchPathError:
            # Distinguish a manually placed oversized (>16 MiB) SUMMARY.md regular file from
            # symlinks/special files so oversized summaries never brick follow-up promotions.
            try:
                s_fd, s_info = _facade_hook('open_regular_contained_nofollow', _io.open_regular_contained_nofollow)(
                    resolution.workspace_root, summary_parts,
                )
                os.close(s_fd)
            except FileNotFoundError:
                has_sum_on_disk = False
            else:
                if s_info.st_size > MAX_TEXT_READ_BYTES:
                    existing_summary_oversized = True
                    has_sum_on_disk = True
                else:
                    raise

    promoted_summary_plan = next(
        (
            plan for plan in reversed(destinations.writes)
            if not plan.superseded
            and plan.status != "unchanged"
            and plan.dest_rel.casefold() == SUMMARY_FILENAME.casefold()
        ),
        None,
    )
    if promoted_summary_plan is not None:
        raw_summary = promoted_summary_plan.cand.data.decode("utf-8", errors="replace")
        fm, body = _index.parse_frontmatter(raw_summary)
        has_sum = True
    elif has_sum_on_disk and not existing_summary_oversized:
        raw_summary = raw_summary_disk
        fm, body = _index.parse_frontmatter(raw_summary)
        has_sum = True
    else:
        raw_summary, fm, body, has_sum = "", {}, "", False
        if existing_summary_oversized:
            warnings.append(
                f"Skipped updating oversized {SUMMARY_FILENAME} (exceeds {MAX_TEXT_READ_BYTES} bytes)"
            )

    prospective_docs = sorted(
        set(destinations.disk_docs)
        | {
            plan.dest_rel
            for plan in destinations.writes
            if not plan.superseded
            and plan.dest_rel.casefold() != SUMMARY_FILENAME.casefold()
            and not any(part.startswith(".") for part in plan.dest_rel.split("/"))
        }
    )
    prior_runs = _index._dedup_str_list(fm.get("run_ids"))
    prior_docs = _index._dedup_str_list(fm.get("documents"))
    merged_runs = _index._dedup_str_list([*prior_runs, *([run_id_clean] if run_id_clean else [])])
    topic_title_str = _index._clean_single_line(
        title
        or _index._scalar_str(fm.get("title"))
        or (existing_topic.title if existing_topic else topic_slug.replace("-", " ").title()),
        max_len=160,
    )
    wrote_any_planned = any(
        not plan.superseded
        and plan.status != "unchanged"
        and destinations.disk_shas.get(plan.dest_rel.casefold()) != plan.cand.sha256
        for plan in destinations.writes
    )

    updated_fm: dict[str, Any] = {}
    prospective_summary = ""
    meta_changed = False
    summary_body = ""
    if has_sum or topic_created:
        updated_fm = dict(fm)
        updated_fm.setdefault("schema_version", 1)
        updated_fm["topic_id"] = topic_id
        updated_fm.setdefault("title", topic_title_str)
        updated_fm.setdefault("date", topic_date)
        updated_fm.setdefault("status", existing_topic.status if existing_topic else "active")
        updated_fm.setdefault("summary", _index._scalar_str(fm.get("summary")))
        if merged_runs:
            updated_fm["run_ids"] = merged_runs
        if topic_created and not updated_fm.get("base_sha"):
            head_sha = _io._git_head_sha(resolution.workspace_root)
            if head_sha:
                updated_fm["base_sha"] = head_sha
        updated_fm["documents"] = prospective_docs
        meta_changed = (
            wrote_any_planned
            or topic_created
            or merged_runs != prior_runs
            or prospective_docs != prior_docs
        )
        if meta_changed:
            updated_fm["updated_at"] = utc_now_iso()
        cleaned_body = body.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n").lstrip("\n")
        summary_body = cleaned_body if cleaned_body.strip() else (
            f"# {topic_title_str}\n\n"
            "<!-- Summarize key findings, decisions, and references here. -->\n"
        )
        prospective_summary = _index.render_frontmatter(updated_fm) + "\n" + summary_body
        if not prospective_summary.endswith("\n"):
            prospective_summary += "\n"

    will_write_summary = (has_sum or topic_created) and (
        meta_changed or not has_sum_on_disk or promoted_summary_plan is not None
    )
    prospective_summary_utf8_len = len(prospective_summary.encode("utf-8")) if will_write_summary else 0
    if will_write_summary and prospective_summary_utf8_len > MAX_TEXT_READ_BYTES:
        raise ResearchPathError(
            f"{SUMMARY_FILENAME} exceeds {MAX_TEXT_READ_BYTES} byte limit "
            f"({prospective_summary_utf8_len} bytes)"
        )
    if will_write_summary:
        prosp_summary_readable = True
    elif has_sum_on_disk and not existing_summary_oversized:
        prosp_summary_readable = len(raw_summary_disk_bytes) <= MAX_TEXT_READ_BYTES
    else:
        prosp_summary_readable = False
    topic_dir_date = ""
    _tdm = _io._DATE_PREFIX_RE.fullmatch(topic_id)
    if _tdm:
        try:
            date_cls.fromisoformat(_tdm.group(1))
            topic_dir_date = _tdm.group(1)
        except ValueError:
            pass
    prosp_status = (
        _index._scalar_str(updated_fm.get("status")).lower()
        if prosp_summary_readable
        else "active"
    ) or "active"
    if prosp_status not in VALID_TOPIC_STATUSES:
        prosp_status = "active"
    prosp_fm_title = _index._scalar_str(updated_fm.get("title")) if prosp_summary_readable else ""
    prosp_fm_summary = _index._scalar_str(updated_fm.get("summary")) if prosp_summary_readable else ""
    prosp_derived_title, prosp_derived_summary = (
        _index._extract_markdown_heading_and_excerpt(summary_body)
        if prosp_summary_readable and summary_body
        else ("", "")
    )
    if not prosp_derived_title:
        first_md = next((d for d in prospective_docs if d.lower().endswith(".md")), "")
        if first_md:
            planned_first = next(
                (p for p in reversed(destinations.writes) if not p.superseded and p.dest_rel == first_md),
                None,
            )
            raw_md = ""
            if planned_first is not None:
                # Match _scan_topics' exact 256 KiB read cap so preflight never predicts a derived
                # title/summary that _scan_topics will skip on oversized replacement notes.
                if len(planned_first.cand.data) <= 256 * 1024:
                    raw_md = planned_first.cand.data.decode("utf-8", errors="replace")
            else:
                try:
                    raw_md = _facade_hook('read_regular_contained', _io.read_regular_contained)(
                        resolution.workspace_root, (*topic_parts, *first_md.split("/")),
                        max_bytes=256 * 1024,
                    ).decode("utf-8", errors="replace")
                except (FileNotFoundError, ResearchPathError):
                    raw_md = ""
            if raw_md:
                md_fm, md_body = _index.parse_frontmatter(raw_md)
                prosp_derived_title = _index._clean_single_line(_index._scalar_str(md_fm.get("title")), max_len=160)
                if not prosp_derived_title:
                    prosp_derived_title, fallback_sum = _index._extract_markdown_heading_and_excerpt(md_body)
                    if not prosp_derived_summary:
                        prosp_derived_summary = fallback_sum
    if not prosp_derived_title:
        prosp_derived_title = topic_slug.replace("-", " ").replace("_", " ").title()
    prosp_title = _index._clean_single_line(
        (prosp_fm_title or prosp_derived_title or topic_title_str)
        if prosp_summary_readable
        else prosp_derived_title,
        max_len=160,
    )
    prosp_summary = _index._clean_single_line(prosp_fm_summary) if prosp_fm_summary else prosp_derived_summary
    prosp_tags = _index._dedup_str_list(
        updated_fm.get("tags") if prosp_summary_readable else (),
        lowercase=True,
    )
    prospective_topic = TopicRecord(
        topic_id=topic_id,
        slug=topic_slug,
        date=(_index._scalar_str(updated_fm.get("date")) if prosp_summary_readable else "") or topic_dir_date,
        title=prosp_title,
        status=prosp_status,
        summary=prosp_summary,
        tags=prosp_tags,
        run_ids=merged_runs if prosp_summary_readable else [],
        base_sha=_index._scalar_str(updated_fm.get("base_sha")) if prosp_summary_readable else "",
        formation=_index._scalar_str(updated_fm.get("formation")) if prosp_summary_readable else "",
        documents=prospective_docs,
        updated_at=_index._scalar_str(updated_fm.get("updated_at")) if prosp_summary_readable else "",
        relative_path=f"{resolution.relative_dir}/{topic_id}",
        has_summary=prosp_summary_readable,
        has_frontmatter=bool(updated_fm) if prosp_summary_readable else False,
    )
    prospective_all_topics = [t for t in topics if t.topic_id != topic_id]
    prospective_all_topics.append(prospective_topic)
    prospective_all_topics.sort(key=lambda t: t.topic_id)
    prospective_all_topics.sort(key=lambda t: t.date, reverse=True)
    prospective_index_block = _index._render_index_block(prospective_all_topics)

    index_leaf, existing_index_raw = _read_existing_index(resolution, research_parts)
    if selftest_mod is not None:
        _check_promotion_metadata_privacy(
            selftest_mod, eff_privacy, warnings,
            topic_id=topic_id, title=title, prospective_topic=prospective_topic,
            prospective_summary=prospective_summary, prospective_index_block=prospective_index_block,
        )

    return _PromotionMetadata(
        summary_content=prospective_summary if will_write_summary else None,
        summary_exists=has_sum_on_disk,
        index_leaf=index_leaf,
        existing_index=existing_index_raw,
        index_block=prospective_index_block,
    )


def _check_promotion_metadata_privacy(
    selftest_mod: Any,
    eff_privacy: str,
    warnings: list[str],
    *,
    topic_id: str,
    title: str,
    prospective_topic: TopicRecord,
    prospective_summary: str,
    prospective_index_block: str,
) -> None:
    """Check both caller metadata and rendered text using strict privacy rules."""
    meta_targets: list[tuple[str, str]] = [
        ("metadata:topic_id", topic_id),
        ("metadata:title", title),
        ("metadata:title", prospective_topic.title),
        ("metadata:summary", prospective_topic.summary),
        ("metadata:tags", "\n".join(prospective_topic.tags)),
    ]
    if prospective_summary:
        meta_targets.append((SUMMARY_FILENAME, prospective_summary))
    meta_targets.append((INDEX_FILENAME, prospective_index_block))

    meta_violations_by_source: dict[str, list[str]] = {}
    for label, text_val in meta_targets:
        if not text_val:
            continue
        found = selftest_mod.assert_privacy_clean(
            text_val, strict=True, allow_test_placeholders=False,
        )
        if not found:
            continue
        bucket = meta_violations_by_source.setdefault(label, [])
        for v in found:
            if v not in bucket:
                bucket.append(v)

    if meta_violations_by_source:
        if eff_privacy == "block":
            meta_failures = [
                {"source": label, "violations": vlist}
                for label, vlist in meta_violations_by_source.items()
            ]
            detail = "; ".join(
                f"{entry['source']} ({', '.join(entry['violations'][:3])})"
                for entry in meta_failures[:5]
            )
            raise ResearchPrivacyError(
                f"Privacy check blocked promotion due to unsafe metadata ({len(meta_failures)}): {detail}",
                violations=meta_failures,
            )
        for label, vlist in meta_violations_by_source.items():
            warnings.append(f"Privacy warning in {label}: {', '.join(vlist[:5])}")


def _plan_promotion_events(
    resolution: ResearchRootResolution,
    topic_id: str,
    run_id_clean: str,
    items_out: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Prepare byte-bounded ledger payloads for the surviving destinations."""
    # Deduplicate surviving items per case-folded destination and pre-plan byte-bounded
    # research.promoted event payloads BEFORE any writes so ledger's 16 KiB cap can never truncate.
    surviving_by_dest: dict[str, dict[str, Any]] = {}
    for item in items_out:
        if item["surviving"]:
            surviving_by_dest[item["dest"].casefold()] = item
    surviving_event_items = list(surviving_by_dest.values())

    def _build_promotion_payload(chunk_items: list[dict[str, Any]], *, include_sources: bool = True) -> dict[str, Any]:
        payload_obj: dict[str, Any] = {
            "topic_id": topic_id,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "promoted_files": [it["dest"] for it in chunk_items],
            "sha256s": [it["sha256"] for it in chunk_items],
        }
        if include_sources:
            payload_obj["source_uris"] = [it["source"] for it in chunk_items]
        return payload_obj

    def _payload_utf8_bytes(obj: dict[str, Any]) -> int:
        return len(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))

    promotion_payloads: list[dict[str, Any]] = []
    if run_id_clean and surviving_event_items:
        cur_chunk: list[dict[str, Any]] = []
        for item in surviving_event_items:
            event_budget = _facade_hook('_PROMOTE_EVENT_MAX_PAYLOAD_BYTES', _io._PROMOTE_EVENT_MAX_PAYLOAD_BYTES)
            cand_chunk = [*cur_chunk, item]
            if (
                len(cand_chunk) <= _io._PROMOTE_EVENT_CHUNK_SIZE
                and _payload_utf8_bytes(_build_promotion_payload(cand_chunk, include_sources=True))
                <= event_budget
            ):
                cur_chunk = cand_chunk
                continue
            if cur_chunk:
                promotion_payloads.append(_build_promotion_payload(cur_chunk, include_sources=True))
                cur_chunk = []
            single_with_src = _build_promotion_payload([item], include_sources=True)
            if _payload_utf8_bytes(single_with_src) <= event_budget:
                cur_chunk = [item]
                continue
            single_min = _build_promotion_payload([item], include_sources=False)
            if _payload_utf8_bytes(single_min) <= event_budget:
                promotion_payloads.append(single_min)
                continue
            raise ResearchError(
                f"Promoted destination record exceeds 12 KiB promotion event payload budget: {item['dest']}"
            )
        if cur_chunk:
            promotion_payloads.append(_build_promotion_payload(cur_chunk, include_sources=True))

    # Pre-validate every planned promotion payload against ledger.shrink_event_payload BEFORE
    # writing any files or updating INDEX.md so a payload can never be published and then truncated.
    if promotion_payloads:
        if __package__:
            from . import ledger as ledger_mod
        else:
            from hflow import ledger as ledger_mod

        for payload_obj in promotion_payloads:
            shrunk = ledger_mod.shrink_event_payload(dict(payload_obj))
            if not isinstance(shrunk, dict) or shrunk.get("truncated") or shrunk != payload_obj:
                raise ResearchError(
                    "Planned research.promoted ledger event would be truncated; aborting before writes"
                )
    return promotion_payloads


def _publish_promotion(
    resolution: ResearchRootResolution,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    destinations: _PromotionDestinations,
    metadata: _PromotionMetadata,
    promotion_payloads: list[dict[str, Any]],
    *,
    topic_id: str,
    topic_created: bool,
    run_id_clean: str,
    active_ledger: Any,
    eff_home: Path | None,
    on_conflict: str,
) -> list[str]:
    """Publish planned files and record their ledger events under the same lock."""
    if metadata.existing_index is not None:
        _assert_index_exchange_available(
            resolution, research_parts, metadata.index_leaf, metadata.existing_index, metadata.index_block,
        )

    _io.mkdir_contained_nofollow(resolution.workspace_root, topic_parts)
    if topic_created and run_id_clean:
        _io._emit_research_event(
            active_ledger,
            run_id_clean,
            "research.initialized",
            {
                "topic_id": topic_id,
                "research_dir": resolution.relative_dir,
                "topic_path": f"{resolution.relative_dir}/{topic_id}",
                "reused": False,
            },
            subject_sha=_io._git_head_sha(resolution.workspace_root),
            home=eff_home,
        )

    # Hold the shared ledger I/O lock across file publication + research.promoted SQLite commits
    # so concurrent prune --apply (which holds LOCK_EX around its final live check + delete) can
    # never race between writing destination files and committing their SQLite protection events.
    from contextlib import nullcontext

    promo_lock_cm: Any = nullcontext()
    if run_id_clean:
        if __package__:
            from . import ledger as ledger_mod
        else:
            from hflow import ledger as ledger_mod

        lock_db_path: Path | None = None
        if active_ledger is not None and getattr(active_ledger, "db_path", None):
            lock_db_path = Path(active_ledger.db_path)
        elif eff_home is not None:
            lock_db_path = Path(eff_home).expanduser().resolve() / "ledger.db"
        else:
            lock_db_path = ledger_mod.default_ledger_path()
        if lock_db_path is not None:
            promo_lock_cm = ledger_mod.ledger_io_lock(lock_db_path, exclusive=False)

    event_ids: list[str] = []
    with promo_lock_cm:
        for plan in destinations.writes:
            if plan.superseded or plan.status == "unchanged":
                continue
            dest_key = plan.dest_rel.casefold()
            if metadata.summary_content is not None and dest_key == SUMMARY_FILENAME.casefold():
                continue
            if destinations.disk_shas.get(dest_key) == plan.cand.sha256:
                continue
            _facade_hook('atomic_write_contained', _io.atomic_write_contained)(
                resolution.workspace_root,
                (*topic_parts, *plan.dest_rel.split("/")),
                plan.cand.data,
                exclusive=(on_conflict != "overwrite" and plan.status in ("created", "renamed")),
            )

        if metadata.summary_content is not None:
            summary_exclusive = (not metadata.summary_exists) and (on_conflict != "overwrite")
            _facade_hook('atomic_write_contained', _io.atomic_write_contained)(
                resolution.workspace_root,
                (*topic_parts, SUMMARY_FILENAME),
                metadata.summary_content,
                exclusive=summary_exclusive,
            )

        # Record research.promoted events IMMEDIATELY after topic files are published (and BEFORE
        # sync_index) while still holding the shared ledger lock so prune cannot delete written files.
        if run_id_clean:
            for payload_obj in promotion_payloads:
                eid = _io._emit_research_event(
                    active_ledger,
                    run_id_clean,
                    "research.promoted",
                    payload_obj,
                    home=eff_home,
                    reject_truncated=True,
                )
                if eid:
                    event_ids.append(eid)
    return event_ids
