"""Compatibility facade for Herdr Flow's project-scoped research APIs.

Implementation modules share filesystem primitives and index handling without
importing this facade. Keep existing import paths and patch points here.
"""

from __future__ import annotations

import codecs
from contextlib import contextmanager
import ctypes
from dataclasses import asdict, dataclass, field
from datetime import date as date_cls, datetime, timezone
import errno
import hashlib
import json
import ntpath
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
from typing import Any, Iterator, Mapping, Sequence
import unicodedata
from urllib.parse import quote as url_quote
import uuid

if __package__:
    from . import contracts as _contracts, model_stack as _models, repo_rules as _rules
    from . import research_io as _io, research_index as _index
    from . import research_lifecycle as _lifecycle, research_ops as _ops
else:
    import research_io as _io
    import research_index as _index
    import research_lifecycle as _lifecycle
    import research_ops as _ops
    from hflow import contracts as _contracts, model_stack as _models, repo_rules as _rules

# Explicit lists preserve existing private cross-module imports and mock targets.
for _module, _names in (
    (_io, """
        RESEARCH_CONFIG_REL
        INDEX_FILENAME
        SUMMARY_FILENAME
        INDEX_START_MARKER
        INDEX_END_MARKER
        WORKER_RESEARCH_PERSISTENCE_HEADER
        RESEARCH_CONTEXT_HEADER
        VALID_TOPIC_STATUSES
        RESEARCH_ARTIFACT_KINDS
        MAX_RESEARCH_FILE_BYTES
        MAX_PROMOTE_FILES
        MAX_PROMOTE_TOTAL_BYTES
        MAX_TEXT_READ_BYTES
        _PROMOTE_EVENT_CHUNK_SIZE
        _PROMOTE_EVENT_MAX_PAYLOAD_BYTES
        _PROMOTE_EVENT_HARD_PAYLOAD_BYTES
        _GIT_TIMEOUT_SECS
        _GIT_STRIP_ENV
        _SLUG_RE
        _DATE_PREFIX_RE
        _ASSETS_MEDIA_EXTS
        _TEXT_EXTS
        _SENSITIVE_EXACT_NAMES
        _SENSITIVE_PREFIXES
        _SENSITIVE_SUFFIXES
        _IGNORED_SCRATCH_BASENAMES
        _NON_RESEARCH_UI_PREFIX
        _NON_RESEARCH_AUTO_KINDS
        _REPO_CONFIG_KNOWN_KEYS
        ResearchError
        ResearchConfigError
        ResearchNotFoundError
        ResearchPathError
        ResearchStagingCleanupError
        ResearchConflictError
        ResearchPrivacyError
        ResearchRootResolution
        TopicRecord
        _git_env
        _run_git
        _git_head_sha
        _resolve_workspace_root
        _resolve_canonical_repo_root_fast
        _validate_component
        _coerce_rel_parts
        validate_relative_research_dir
        _validate_topic_subpath
        _validate_worktree_rel_path
        _open_dir_chain_nofollow
        verify_contained_dir_nofollow
        mkdir_contained_nofollow
        open_regular_contained_nofollow
        read_regular_contained
        _REPO_LOCKS_GUARD
        _REPO_LOCKS
        _REPO_LOCK_DEPTH
        _CAS_LOCKS_GUARD
        _CAS_LOCKS
        _CAS_ACTIVE
        _is_valid_git_dir
        _resolve_repo_lock_path
        _research_repo_lock
        _target_cas_lock
        _probe_atomic_exchange_supported
        _rename_exclusive_at
        _rename_swap_at
        _verify_fd_matches_quad_and_sha
        _snapshot_parked_entry
        _restore_displaced_after_swap
        _atomic_write_contained_with_stat
        atomic_write_contained
        _is_sensitive_source_path
        _expand_path_with_env
        _effective_home
        _load_user_config_for_home
        _coerce_bool_env
        _clamp_int
        _resolve_cli_research_dir
        _read_repo_research_config
        _apply_policy_layer
        _SAFE_TOPIC_SLUG_HINT_RE
        validate_topic_slug_hint
        _HOST_CLI_HOME_MARKERS
        _HOST_CLI_HOME_ENV_VARS
        _paths_overlap_fs
        _assert_not_host_cli_home
        resolve_research_root
        _walk_contained_rel_files_nofollow
        _emit_research_event
        _lstat_contained_exists
        _fs_is_case_insensitive
        _fs_rel_key
        _resolve_ondisk_dir_casing_nofollow
        _worktree_is_case_insensitive
        _dedupe_worktree_rel_paths
        fcntl
        _facade_hook
    """),
    (_index, """
        _FRONTMATTER_KEY_RE _INT_RE _FRONTMATTER_KEY_ORDER _rollback_index_if_unchanged
        _strip_inline_yaml_comment _parse_yaml_scalar _parse_inline_yaml_list parse_frontmatter
        _format_yaml_value render_frontmatter normalize_slug _validate_iso_date _dedup_str_list
        _scalar_str _clean_single_line _extract_markdown_heading_and_excerpt is_root_index_rel
        _DEFAULT_INDEX_HEADER _normalize_outer_region _extract_index_custom_outer
        root_index_has_custom_content is_skippable_generated_root_index
        _list_topic_documents_nofollow _scan_topics _find_topic _escape_md_cell
        _escape_md_link_label _render_index_row _render_index_block _inline_code_span_ranges
        _is_indented_code_line _validate_index_sentinels _splice_index_document
        _resolve_existing_index_leaf sync_index list_topics show_topic
    """),
    (_ops, """
        init_topic _init_topic_locked _CandidateSource _read_external_regular_nofollow
        _walk_dir_fd_nofollow _walk_external_dir_nofollow _strip_research_topic_prefix
        _decode_text_variants_for_privacy _collect_run_notes _collect_from_worktree
        _route_destination_rel _next_renamed_rel promote_research
        _execute_promote_phases_2_and_3
    """),
    (_lifecycle, """
        _resolve_runner_cli _is_qa_fix_role _escape_glob_literal _classify_research_write_scope
        _allowed_paths_cover_research_dir build_worker_research_persistence_directive
        _sanitize_context_field format_briefing_research_context discover_worktree_research
        audit_run_research salvage_worktree_research
    """),
    (_contracts, """
        DEFAULT_RESEARCH_AUTO_INDEX_ON_CLOSEOUT DEFAULT_RESEARCH_DIR
        DEFAULT_RESEARCH_INJECT_CONTEXT DEFAULT_RESEARCH_INJECT_DIRECTIVE
        DEFAULT_RESEARCH_MAX_CONTEXT_CHARS DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS
        DEFAULT_RESEARCH_PRESERVE_RACE_LOSERS DEFAULT_RESEARCH_PRIVACY_CHECK ENV_HFLOW_HOME
        ENV_HFLOW_RESEARCH_CONTEXT ENV_HFLOW_RESEARCH_DIR FORBIDDEN_RESEARCH_ROOTS
        RESEARCH_PRIVACY_MODES ResearchPolicy load_user_config normalize_research_root_dir
        research_config utc_now_iso
    """),
    (_models, """
        DEFAULT_SLOT_RULES canonical_slot
    """),
    (_rules, """
        match_rule_packs resolve_repo_identity
    """),
):
    globals().update((_name, getattr(_module, _name)) for _name in _names.split())
del _module, _names


__all__ = [
    "DEFAULT_RESEARCH_DIR",
    "RESEARCH_CONFIG_REL",
    "INDEX_FILENAME",
    "is_root_index_rel",
    "root_index_has_custom_content",
    "is_skippable_generated_root_index",
    "SUMMARY_FILENAME",
    "INDEX_START_MARKER",
    "INDEX_END_MARKER",
    "WORKER_RESEARCH_PERSISTENCE_HEADER",
    "RESEARCH_CONTEXT_HEADER",
    "VALID_TOPIC_STATUSES",
    "RESEARCH_ARTIFACT_KINDS",
    "FORBIDDEN_RESEARCH_ROOTS",
    "RESEARCH_PRIVACY_MODES",
    "MAX_RESEARCH_FILE_BYTES",
    "MAX_PROMOTE_FILES",
    "MAX_PROMOTE_TOTAL_BYTES",
    "ResearchError",
    "ResearchConfigError",
    "ResearchNotFoundError",
    "ResearchPathError",
    "ResearchStagingCleanupError",
    "ResearchConflictError",
    "ResearchPrivacyError",
    "ResearchRootResolution",
    "TopicRecord",
    "validate_relative_research_dir",
    "verify_contained_dir_nofollow",
    "mkdir_contained_nofollow",
    "open_regular_contained_nofollow",
    "read_regular_contained",
    "atomic_write_contained",
    "resolve_research_root",
    "parse_frontmatter",
    "render_frontmatter",
    "normalize_slug",
    "init_topic",
    "list_topics",
    "show_topic",
    "sync_index",
    "promote_research",
    "build_worker_research_persistence_directive",
    "format_briefing_research_context",
    "discover_worktree_research",
    "audit_run_research",
    "salvage_worktree_research",
]
