"""Runner admission, scheduling, and verification for L3 compute resources."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
import hashlib
import inspect
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit
from urllib.request import url2pathname

from . import executor_manifest, model_stack, v1_driver
from .compute_pool import ComputePool, extract_failed_targets, remote_checkout_ignores_dirty_edits
from .contracts import (
    DEFAULT_MIN_QUALITY_RELIABILITY,
    DEFAULT_MIN_RELIABILITY_SAMPLES,
    DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS,
    FleetNode,
    strip_sre_token_env,
    RunnerHealth,
    RunnerProfile,
    RunnerTelemetryStats,
    VerifyResult,
    compute_pool_config,
)

if TYPE_CHECKING:
    from .ledger import Ledger


_CURSOR_FAMILIES = {
    "cursor-high": "claude",
    "cursor-mid": "grok",
    "cursor-sonnet": "claude",
    "cursor-low": "grok",
    "cursor-glm": "glm",
}
_ALIASES = {
    "cursor": "cursor-mid",
    "cursor-agent": "cursor-mid",
    "cursor-opus": "cursor-high",
    "opus": "cursor-high",
    "sonnet": "cursor-sonnet",
    "grok-cli": "grok",
    "glm": "cursor-glm",
    "glm-5.2": "cursor-glm",
    "glm-5p3": "glm-5.3",
    "omp-glm": "glm-5.3",
    "glm-5.3-flash": "omp:zai-org/GLM-5.3-Flash",
}
# Tier, model, model family.
_BUILTINS = {
    "codex": ("high", "", "openai"),
    "claude": ("high", "", "claude"),
    "agy": ("high", "", "gemini"),
    "cursor-high": ("high", "", "claude"),
    "grok": ("mid", "grok-4.7@500k", "grok"),
    "cursor-mid": ("mid", "", "grok"),
    "cursor-sonnet": ("mid", "", "claude"),
    "omp": ("low", "grok-4.7", "grok"),
    "cursor-low": ("low", "", "grok"),
    "cursor-glm": ("low", "", "glm"),
    "glm-5.3": ("low", "zai-org/GLM-5.3", "glm"),
    "mock": ("low", "", "mock"),
}
_DYNAMIC_BASES = {"codex", "claude", "agy", "grok", "omp", *_CURSOR_FAMILIES}
_MODEL_FAMILIES = (
    (r"claude|opus|sonnet|haiku|fable", "claude"),
    (r"grok", "grok"),
    (r"gemini", "gemini"),
    (r"glm", "glm"),
    (r"gpt|codex|o[134]", "openai"),
    (r"deepseek", "deepseek"),
    (r"qwen", "qwen"),
    (r"kimi", "kimi"),
    (r"llama", "llama"),
    (r"mistral|codestral|devstral|magistral", "mistral"),
    (r"minimax", "minimax"),
)
_QUOTA_EXHAUSTED_PATTERN_TEXTS = (
    r"\bquota_exhausted\b",
    r"\binsufficient_quota\b",
    r"\bRESOURCE_EXHAUSTED\b",
    r"\b402\s+payment\s+required\b|\bpayment\s+required\b",
    r"credit\s+balance\s+is\s+too\s+low|insufficient\s+(?:credits?|balance|funds)\b",
    r"(?:usage|credit|account)\s+balance\s+(?:is\s+)?(?:exhausted|depleted)\b",
    r"account\s+balance\s+is\s+insufficient|out\s+of\s+(?:credits?|quota|extra\s+usage|fast\s+requests)\b",
    r"exceeded\s+your\s+(?:current\s+)?(?:quota|usage\s+limit|monthly\s+limit|billing\s+limit)",
    r"(?:hit|reached)\s+(?:your\s+)?(?:[\w-]+\s+){0,3}(?:usage|weekly|monthly|daily|5-hour|spending|billing|credit)\s+limit\b",
    r"(?:usage|weekly|monthly|daily|5-hour|spending|billing)\s+(?:hard\s+)?limit\s+(?:reached|exceeded|exhausted)\b",
    r"(?:weekly|monthly|daily|5-hour|usage)\s+limit\s*:\s*(?:only\s+)?0(?:\.0+)?%\s*(?:left|remaining)\b",
    r"quota\s+(?:exhausted|depleted)\b|no\s+remaining\s+quota\b",
    r"(?:exhausted\s+your\s+capacity\s+on\s+this\s+model|model\s+capacity\s+exhausted)",
    r"upgrade\s+your\s+plan\s+to\s+continue",
    r"(?:额度不足|额度已用完|额度用尽|额度耗尽|配额已用尽|配额耗尽|配额不足|余额不足|套餐额度已用完)",
    r"100%\s+of\s+your\s+weekly\s+limit",
    r"used\s+all\s+your\s+messages",
    r"usage\s+hard\s+cap",
)
QUOTA_EXHAUSTED_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(pat, re.IGNORECASE) for pat in _QUOTA_EXHAUSTED_PATTERN_TEXTS
)
_QUOTA_EXHAUSTED_FAILURE_RE = "|".join(f"(?:{pat})" for pat in _QUOTA_EXHAUSTED_PATTERN_TEXTS)

_RATE_LIMIT_EXHAUSTION_RE = re.compile(
    r"\b429\b|rate[\s_-]+limit(?:\s+(?:exceeded|reached|hit))?|quota\s+exceeded|too\s+many\s+requests",
    re.IGNORECASE,
)
_QUOTA_WARNING_NONZERO_LEFT_RE = re.compile(
    r"(?:(?<!\d)(?:[1-9]\d*(?:\.\d+)?|0\.0*[1-9]\d*)\s*%\s*"
    r"(?:of\s+(?:your\s+)?(?:[\w-]+\s+){0,3})?"
    r"(?:left|remaining|remains)\b"
    r"|(?:remaining|left)\s*:\s*(?:[1-9]\d*(?:\.\d+)?|0\.0*[1-9]\d*)\s*%)",
    re.IGNORECASE,
)
_QUOTA_UPGRADE_ONLY_RE = re.compile(r"upgrade\s+your\s+plan\s+to\s+continue", re.IGNORECASE)
_QUOTA_FENCE_OPEN_RE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
_QUOTA_DIFF_START_RE = re.compile(r"^(?:diff --git |@@ -\d+|--- (?:/dev/null|a/)|\+\+\+ (?:/dev/null|b/))")
_QUOTA_DIFF_LINE_RE = re.compile(r"^(?: |\+|-|\\ No newline|diff --git |index |--- |\+\+\+ |@@ )")
_QUOTA_DIFF_CHANGE_RE = re.compile(r"^(?:\+|-)(?!--|\+\+)")
_MODEL_CAPACITY_RE = re.compile(
    r"exhausted\s+your\s+capacity\s+on\s+this\s+model|model\s+capacity\s+exhausted",
    re.IGNORECASE,
)
_QUOTA_CODE_LINE_SKIP_RE = re.compile(
    r"^(?:[|+\-`\"'#>]|//|[rRbBuUfF]{1,2}[\"']|def\s|class\s|import\s|from\s)"
)
_QUOTA_HANDOFF_START_RE = re.compile(
    r"^\s*(?:[-*•]\s+|(?:[❯›>]\s+|(?:User|Prompt|System)\s*:\s+))?\[(?:Quota\s+)?Failover\s+Handoff\b[^\]]*\]",
    re.IGNORECASE,
)
_QUOTA_HANDOFF_CONT_RE = re.compile(
    r"^\s*(?:Continue\s+the\s+same\s+task|First\s+inspect\b|You\s+are\s+taking\s+over\b|"
    r"Do\s+not\s+discard\b|preserve\s+valid\s+progress\b|exhaustion\s*\(|[a-z])",
)
_QUOTA_PROMPT_SECTION_HEADER_RE = re.compile(
    r"^\s*(?:"
    r"#+\s*Briefing\s*:"
    r"|##+\s*(?:目标|非目标|允许路径|验收标准|约束|背景|要求|"
    r"(?:Objective|Goals?|Non-Goals?|Allowed\s+Paths|Constraints|Acceptance\s+Criteria)\b)"
    r"|(?:Task|Role|Briefing|Allowed\s+paths)\s*:"
    r")",
    re.IGNORECASE,
)
_QUOTA_PROMPT_CONTINUATION_LINE_RE = re.compile(
    r"^\s*(?:#+\s|>\s?|[-*•]\s+|\d+[.)]\s+|(?:Task|Role|Briefing|Allowed\s+paths|run_id|attempt_id|base_sha|target_ref)\s*:)",
    re.IGNORECASE,
)
_QUOTA_REAL_ERROR_LINE_RE = re.compile(
    r"^\s*(?:Error|APIError|RateLimitError|Fatal|Exception|Traceback|"
    r"HTTP\s+402|RESOURCE_EXHAUSTED|openai\.\w*Error|anthropic\.\w*Error|"
    r"google\.\w*Error|Cursor:|Claude\s+usage\s+limit|请求失败[：:]|\[(?:ERROR|402)\])",
    re.IGNORECASE,
)
_QUOTA_STANDALONE_PROVIDER_ERROR_RE = re.compile(
    r"^\s*(?:"
    r"you(?:'ve|\s+have)\s+(?:reached|hit|exceeded)\s+your\s+(?:usage|quota|spending|credit)\s+limit"
    r"|your\s+(?:account|organization|workspace)\s+(?:has\s+)?(?:run\s+out\s+of\s+credits?|reached\s+its\s+(?:usage|spending)\s+limit)"
    r"|billing\s+hard\s+limit\s+has\s+been\s+reached"
    r"|insufficient\s+(?:quota|credits?|balance)"
    r"|quota\s+exceeded"
    r"|out\s+of\s+(?:credits?|usage\s+quota)"
    r"|usage\s+limit\s+(?:reached|exceeded)"
    r")",
    re.IGNORECASE,
)
_QUOTA_BLOCKQUOTE_RE = re.compile(r"^\s*>")
_QUOTA_TEST_ASSERT_OR_REGEX_RE = re.compile(
    r"\bassert(?:Equal|NotEqual|True|False|IsNone|IsNotNone|In|NotIn|Raises|Regex)?\s*(?:\(|\s)"
    r"|\bself\.assert\w*\s*\("
    r"|\bexpect\s*\("
    r"|\b\w*(?:regex|regexp|pattern|patterns)\s*[:=]"
    r"|re\.(?:compile|search|match|fullmatch)\s*\("
    r"|QUOTA_EXHAUSTED_PATTERNS|_QUOTA_EXHAUSTED_PATTERN_TEXTS",
    re.IGNORECASE,
)
_QUOTA_STRUCTURED_ERROR_PAYLOAD_RE = re.compile(
    r"""\{[^{}]*["'](?:error|message|status|code|detail|type)["']\s*:"""
    r"""|\b(?:desc|message|detail|error)\s*=\s*["']""",
    re.IGNORECASE,
)
_QUOTA_QUOTED_LITERAL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"`[^`\n]+`"),
    re.compile(r'"[^"\n]+"'),
    re.compile(r"(?<!\w)'(?:[^'\n]|(?<=\w)'(?=\w))+'(?!\w)"),
    re.compile(r"“[^”\n]+”"),
    re.compile(r"「[^」\n]+」"),
    re.compile(r"『[^』\n]+』"),
    re.compile(r"‘[^’\n]+’"),
)


def _strip_quoted_quota_literals(line: str) -> str:
    """Remove inline quoted/backtick literal spans on non-error-payload lines."""
    if _QUOTA_STRUCTURED_ERROR_PAYLOAD_RE.search(line) or _QUOTA_REAL_ERROR_LINE_RE.match(line):
        return line
    cleaned = line
    for pat in _QUOTA_QUOTED_LITERAL_PATTERNS:
        cleaned = pat.sub(" ", cleaned)
    return cleaned

_FAILURE_RULES = (
    ("model_not_found", "degraded", 300,
     r"\bno\s+such\s+model\b|\bunrecognized\s+model\b|\bmodel\s+not\s+supported\b|"
     r"\bnot\s+available\s+in\s+your\s+plan\b|\bnot\s+supported\s+by\s+this\s+account\b|"
     r"\b(?:invalid|unknown|retired)\s+model\b"),
    ("cli_compat", "blocked", 1800,
     r"\b(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)s?\b|"
     r"unexpected\s+(?:argument|value)\b|invalid\s+value\s+for\b|"
     r"plan\s+model\s+not\s+specified"),
    ("missing_key", "blocked", 1800, r"no\s+api\s+key\s+found|invalid\s+api\s+key"),
    ("auth", "blocked", 900,
     r"authentication\s+(?:required|failed)|session\s+(?:has\s+)?expired|"
     r"choose\s+a\s+sign[- ]in\s+method|\b401\b|\bsign_in_unrenewed\b"),
    ("quota_exhausted", "blocked", DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS, _QUOTA_EXHAUSTED_FAILURE_RE),
    ("rate_limit", "degraded", 180,
     r"\b429\b|rate[\s_-]+limit|quota\s+exceeded|too\s+many\s+requests"),
    ("network", "degraded", 30, r"connection\s+failed|\b(?:timeout|timed\s+out|reset|econnreset)\b"),
)
_HELP_FLAGS = re.compile(r"(?<![\w-])(--[\w][\w-]*|-[a-zA-Z])(?=[\s,=\]|>/]|$)")
_MODEL_ROW = re.compile(r"^\s*(?:[-*•]\s+)?([\w./:@=,\[\]-]+)(?:\s+.*)?$")


def _catalog_lists_model(entry, model_id: str) -> bool:
    target = (model_id or "").strip()
    low = target.lower()
    if not low:
        return False
    if entry.default_model and entry.default_model.lower() == low:
        return True
    for model in entry.models:
        mid = model.model_id.lower()
        if mid == low or ("/" in target and mid.endswith("/" + low)):
            return True
    return False


def _runner_id(value: str) -> str:
    name, sep, model = value.strip().partition(":")
    name = name.lower()
    if not sep:
        return _ALIASES.get(name, name)
    return f"{name}:{model.strip()}"


def _model_family(model: str) -> str:
    # Unified family detector in model_stack (evaluates leaf before provider prefix).
    return model_stack.detect_model_family(model)


def _provider_governed_slot(runner_id: str, executor) -> bool:
    rule = executor[2] if executor is not None else None
    return rule is not None and ":" not in runner_id and model_stack._has_provider_policy(rule)


def _collect_headerless_diff_runs(
    raw_lines: Sequence[str],
    skip_mask: Sequence[bool],
) -> tuple[list[bool], set[int]]:
    """Find contiguous headerless diff runs on lines where ``skip_mask`` is False.

    Returns ``(run_mask, strict_inner_context)`` where ``run_mask`` marks lines belonging
    to headerless diff runs and ``strict_inner_context`` marks leading-space context lines
    strictly between ``first_chg`` and ``last_chg`` of a real diff run (containing ``+`` or
    non-bullet ``-`` lines).
    """
    total = len(raw_lines)
    run_mask = [False] * total
    strict_inner: set[int] = set()
    _diff_real_minus_re = re.compile(r"^-(?:\S| {2,}|\t)")
    idx = 0
    while idx < total:
        if skip_mask[idx] or not raw_lines[idx].startswith((" ", "+", "-", "\\ No newline")):
            idx += 1
            continue
        run_start = idx
        has_plus = False
        has_minus = False
        has_real_minus = False
        change_positions: list[int] = []
        while idx < total and not skip_mask[idx] and (
            not raw_lines[idx] or raw_lines[idx].startswith((" ", "+", "-", "\\ No newline"))
        ):
            ln = raw_lines[idx]
            if _QUOTA_DIFF_CHANGE_RE.match(ln):
                change_positions.append(idx)
                if ln.startswith("+"):
                    has_plus = True
                elif ln.startswith("-"):
                    has_minus = True
                    if _diff_real_minus_re.match(ln):
                        has_real_minus = True
            idx += 1
        if not change_positions:
            continue
        first_chg, last_chg = change_positions[0], change_positions[-1]
        is_deletion_hunk = has_real_minus or len(change_positions) >= 2
        for pos in range(run_start, idx):
            ln = raw_lines[pos]
            if not ln:
                continue
            if ln.startswith(("+", "-", "\\ No newline")):
                run_mask[pos] = True
            elif has_plus or is_deletion_hunk or (has_minus and first_chg <= pos <= last_chg) or (
                ln.startswith(" ") and not ln.startswith("  ")
            ):
                run_mask[pos] = True
                if (has_plus or has_real_minus) and first_chg < pos < last_chg and ln.startswith(" "):
                    strict_inner.add(pos)
    return run_mask, strict_inner


def quota_block_skip_mask(
    raw_lines: Sequence[str], *, allow_top_clipped_fence: bool = True,
) -> list[bool]:
    """Return a per-line boolean mask marking Markdown fenced code blocks and unified diffs.

    Explicit unified diff hunks (`@@ ... @@` / `diff --git`) are masked first so fenced code
    markers inside diff hunks never pair with outside fences. Balanced Markdown fences are
    preserved even when they contain `+`/`-` diff lines; only leading-space fence markers
    sandwiched inside a headerless diff run (or left unclosed inside a headerless diff run)
    are treated as diff context rather than Markdown fences. When `allow_top_clipped_fence=False`
    (complete process stdout/stderr starting at byte 0), an unclosed bare fence after preamble
    prose opens a fenced block through EOF per CommonMark.
    """
    total = len(raw_lines)
    diff_skip = [False] * total
    in_diff_hunk = False
    for idx, raw_ln in enumerate(raw_lines):
        if _QUOTA_DIFF_START_RE.match(raw_ln):
            in_diff_hunk = True
            diff_skip[idx] = True
            continue
        if in_diff_hunk:
            if not raw_ln or _QUOTA_DIFF_LINE_RE.match(raw_ln):
                diff_skip[idx] = True
                continue
            in_diff_hunk = False

    headerless_mask, strict_inner_ctx = _collect_headerless_diff_runs(raw_lines, diff_skip)
    skip_idx = list(diff_skip)
    fences: list[tuple[int, str, int, bool]] = []
    for idx, raw_ln in enumerate(raw_lines):
        if diff_skip[idx]:
            continue
        m = _QUOTA_FENCE_OPEN_RE.match(raw_ln)
        if m:
            marker, rest = m.group(1), m.group(2)
            fences.append((idx, marker[0], len(marker), not rest.strip()))

    num_fences = len(fences)
    suf_max_bare_bt = [0] * (num_fences + 1)
    suf_max_bare_td = [0] * (num_fences + 1)
    for pf in range(num_fences - 1, -1, -1):
        _fi, fch, flen_i, fbare = fences[pf]
        suf_max_bare_bt[pf] = max(suf_max_bare_bt[pf + 1], flen_i if (fbare and fch == "`") else 0)
        suf_max_bare_td[pf] = max(suf_max_bare_td[pf + 1], flen_i if (fbare and fch == "~") else 0)

    pref_nonempty = [0] * (total + 1)
    pref_jsonl = [0] * (total + 1)
    for idx_p, raw_ln in enumerate(raw_lines):
        is_ne = False
        is_jl = False
        if not diff_skip[idx_p]:
            ls = raw_ln.lstrip()
            if ls:
                is_ne = True
                if ls.startswith("{") and ls[1:].lstrip().startswith('"'):
                    is_jl = True
        pref_nonempty[idx_p + 1] = pref_nonempty[idx_p] + (1 if is_ne else 0)
        pref_jsonl[idx_p + 1] = pref_jsonl[idx_p] + (1 if is_jl else 0)

    def _has_unspanned_jsonl(lo: int, hi: int, covered_spans: list[tuple[int, int]]) -> bool:
        """Return True in O(1 + len(covered_spans)) if any line in [lo, hi) outside covered_spans is JSONL."""
        total_jl = pref_jsonl[hi] - pref_jsonl[lo]
        if total_jl <= 0:
            return False
        if not covered_spans:
            return True
        covered_jl = 0
        for s_lo, s_hi in covered_spans:
            c_lo = lo if lo > s_lo else s_lo
            c_hi = hi - 1 if (hi - 1) < s_hi else s_hi
            if c_lo <= c_hi:
                covered_jl += pref_jsonl[c_hi + 1] - pref_jsonl[c_lo]
        return total_jl > covered_jl

    def _scan_fences(
        start_line: int,
        start_pos: int,
        excluded: set[int],
        top_clipped_allowed: bool,
    ) -> tuple[list[tuple[int, int]], tuple[int, str, int, bool] | None, int | None, int | None, int, dict[str, int]]:
        spans: list[tuple[int, int]] = []
        max_span_len_by_ch: dict[str, int] = {}
        open_fence: tuple[int, str, int, bool] | None = None
        longer_close: int | None = None
        clipped_before_lang: int | None = None
        cur_pos = start_pos
        while cur_pos < num_fences and fences[cur_pos][0] < start_line:
            cur_pos += 1
        for pos_f in range(cur_pos, num_fences):
            f_idx, ch, flen, is_bare = fences[pos_f]
            if f_idx in excluded:
                continue
            if open_fence is None:
                if f_idx in strict_inner_ctx:
                    continue
                if headerless_mask[f_idx]:
                    suf_bare = suf_max_bare_bt[pos_f + 1] if ch == "`" else suf_max_bare_td[pos_f + 1]
                    if suf_bare < flen:
                        # Unclosable fence inside a headerless diff run is diff context, not an open block.
                        continue
                open_fence = (f_idx, ch, flen, is_bare)
                continue
            o_idx, o_ch, o_len, o_bare = open_fence
            if (
                top_clipped_allowed
                and not spans
                and o_bare
                and not headerless_mask[o_idx]
                and not is_bare
                and ch == o_ch
                and flen >= o_len
                and (suf_max_bare_bt[pos_f + 1] if ch == "`" else suf_max_bare_td[pos_f + 1]) >= flen
                and pref_jsonl[o_idx] == pref_jsonl[start_line]
                and pref_nonempty[o_idx] > pref_nonempty[start_line]
            ):
                close_match: int | None = None
                for c_pos in range(pos_f + 1, num_fences):
                    c_idx, c_ch, c_len, c_bare = fences[c_pos]
                    if c_idx not in excluded and c_ch == ch and c_len >= flen and c_bare:
                        close_match = c_idx
                        break
                if close_match is not None:
                    # Union [start_line .. close_match] covers both scrolled-off bare close before a
                    # complete language-tagged block AND a complete bare fence containing a literal
                    # language-tagged fence line, while leaving real errors after close_match unmasked.
                    clipped_before_lang = close_match
                    break
            if ch == o_ch and flen >= o_len and is_bare:
                if (
                    top_clipped_allowed
                    and not spans
                    and not headerless_mask[o_idx]
                    and flen > o_len
                    and pref_jsonl[o_idx] == pref_jsonl[start_line]
                    and pref_nonempty[o_idx] > pref_nonempty[start_line]
                ):
                    longer_close = f_idx
                    break
                spans.append((o_idx, f_idx))
                prev_max = max_span_len_by_ch.get(o_ch, 0)
                if flen > prev_max:
                    max_span_len_by_ch[o_ch] = flen
                open_fence = None
        return spans, open_fence, longer_close, clipped_before_lang, cur_pos, max_span_len_by_ch

    scan_from = 0
    fence_pos = 0
    excluded_fences: set[int] = set()
    while scan_from < total:
        top_clipped_allowed = allow_top_clipped_fence and scan_from == 0
        spans, open_fence, longer_close, clipped_before_lang, fence_pos, max_span_len_by_ch = _scan_fences(
            scan_from, fence_pos, excluded_fences, top_clipped_allowed,
        )
        if clipped_before_lang is not None:
            for i in range(scan_from, clipped_before_lang + 1):
                skip_idx[i] = True
            scan_from = clipped_before_lang + 1
            continue
        if longer_close is not None:
            for i in range(scan_from, longer_close + 1):
                skip_idx[i] = True
            scan_from = longer_close + 1
            continue
        if open_fence is not None and headerless_mask[open_fence[0]]:
            # Unclosed fence inside a headerless diff run is diff context, not an open Markdown block
            # (checked before top-clipped bare close so it never swallows earlier real 429s).
            for s_start, s_end in spans:
                for i in range(s_start, s_end + 1):
                    skip_idx[i] = True
            excluded_fences.add(open_fence[0])
            scan_from = open_fence[0] + 1
            continue
        if (
            top_clipped_allowed
            and open_fence is not None
            and open_fence[3]
            and (
                not spans
                or (
                    open_fence[1] in max_span_len_by_ch
                    and open_fence[2] > max_span_len_by_ch[open_fence[1]]
                )
            )
            and not _has_unspanned_jsonl(scan_from, open_fence[0], spans)
            and pref_nonempty[open_fence[0]] > pref_nonempty[scan_from]
        ):
            # Bare fence left unclosed at EOF with content above -> clipped top closing fence.
            for i in range(scan_from, open_fence[0] + 1):
                skip_idx[i] = True
            scan_from = open_fence[0] + 1
            continue
        for s_start, s_end in spans:
            for i in range(s_start, s_end + 1):
                skip_idx[i] = True
        if open_fence is not None:
            for i in range(open_fence[0], total):
                skip_idx[i] = True
        break

    final_headerless, _ = _collect_headerless_diff_runs(raw_lines, skip_idx)
    for i, marked in enumerate(final_headerless):
        if marked:
            skip_idx[i] = True

    in_handoff = False
    handoff_lines = 0
    handoff_ended_sentence = False
    in_prompt_section = False
    in_prompt_paragraph = False
    for idx, raw_ln in enumerate(raw_lines):
        if skip_idx[idx]:
            in_handoff = False
            handoff_lines = 0
            handoff_ended_sentence = False
            in_prompt_paragraph = False
            continue
        stripped = raw_ln.strip()
        if not stripped:
            in_handoff = False
            handoff_lines = 0
            handoff_ended_sentence = False
            in_prompt_paragraph = False
            continue
        if _QUOTA_BLOCKQUOTE_RE.match(raw_ln):
            skip_idx[idx] = True
            in_handoff = False
            handoff_lines = 0
            handoff_ended_sentence = False
            continue
        if _QUOTA_HANDOFF_START_RE.match(raw_ln):
            skip_idx[idx] = True
            in_handoff = True
            handoff_lines = 1
            handoff_ended_sentence = stripped.endswith((".", "。", "!"))
            continue
        if _QUOTA_PROMPT_SECTION_HEADER_RE.match(raw_ln):
            skip_idx[idx] = True
            in_handoff = False
            handoff_lines = 0
            handoff_ended_sentence = False
            in_prompt_section = True
            in_prompt_paragraph = True
            continue
        if in_handoff:
            if (
                stripped.startswith(("{", "["))
                or _QUOTA_REAL_ERROR_LINE_RE.match(raw_ln)
                or _QUOTA_STANDALONE_PROVIDER_ERROR_RE.match(raw_ln)
                or handoff_lines >= 6
                or (handoff_ended_sentence and not _QUOTA_HANDOFF_CONT_RE.match(raw_ln))
            ):
                in_handoff = False
                handoff_lines = 0
                handoff_ended_sentence = False
            else:
                skip_idx[idx] = True
                handoff_lines += 1
                handoff_ended_sentence = stripped.endswith((".", "。", "!"))
                continue
        if in_prompt_section:
            if (
                stripped.startswith(("{", "["))
                or _QUOTA_REAL_ERROR_LINE_RE.match(raw_ln)
                or _QUOTA_STANDALONE_PROVIDER_ERROR_RE.match(raw_ln)
            ):
                in_prompt_section = False
                in_prompt_paragraph = False
            elif in_prompt_paragraph or _QUOTA_PROMPT_CONTINUATION_LINE_RE.match(raw_ln):
                skip_idx[idx] = True
                in_prompt_paragraph = True
                continue
            else:
                in_prompt_section = False
                in_prompt_paragraph = False
    return skip_idx


def match_quota_annotated_window(
    annotated: Sequence[tuple[str, bool, bool]],
    *,
    include_rate_limit: bool = False,
    tail_lines: int = 40,
    rate_limit_entries: Sequence[bool] | None = None,
) -> str | None:
    """Scan the last `tail_lines` annotated `(text, skip_block, is_nonzero_warn)` entries."""
    limit = max(1, int(tail_lines))
    start = max(0, len(annotated) - limit)
    window = annotated[start:]
    if not window:
        return None
    rl_flags = rate_limit_entries[start:] if rate_limit_entries is not None else None
    base_patterns = QUOTA_EXHAUSTED_PATTERNS
    rl_patterns = (*QUOTA_EXHAUSTED_PATTERNS, _RATE_LIMIT_EXHAUSTION_RE)
    for pos in range(len(window) - 1, -1, -1):
        ln, skip_block, is_nonzero_warn = window[pos]
        if skip_block or is_nonzero_warn:
            continue
        if (
            _QUOTA_CODE_LINE_SKIP_RE.match(ln)
            or _QUOTA_HANDOFF_START_RE.match(ln)
            or _QUOTA_PROMPT_SECTION_HEADER_RE.match(ln)
            or _QUOTA_TEST_ASSERT_OR_REGEX_RE.search(ln)
        ):
            continue
        effective_ln = _strip_quoted_quota_literals(ln)
        if not effective_ln.strip():
            continue
        use_rl = include_rate_limit or (rl_flags is not None and bool(rl_flags[pos]))
        patterns = rl_patterns if use_rl else base_patterns
        hard_patterns = tuple(p for p in patterns if p.pattern != _QUOTA_UPGRADE_ONLY_RE.pattern)
        prev_was_warn = pos > 0 and window[pos - 1][2]
        active_patterns = hard_patterns if prev_was_warn else patterns
        for pat in active_patterns:
            if pat.search(effective_ln):
                return ln[:180]
    return None


def detect_quota_exhausted(
    text: str, *, include_rate_limit: bool = False, tail_lines: int = 40,
) -> str | None:
    """Detect quota, credit, billing, or usage-limit exhaustion in CLI output.

    Ignores Markdown fenced code blocks (including fences whose opening scrolled off
    the top of the captured screen), unified diff hunks and headerless diff context
    runs, quoted code lines, and non-zero remaining-quota warnings (such as
    ``weekly limit: only 3% left`` or ``3 % remains — upgrade your plan to continue``)
    so active workers are never prematurely replaced. Returns the matched excerpt
    (up to 180 chars) or ``None``.
    """
    clean = v1_driver.strip_ansi(text or "")
    raw_lines = clean.splitlines()
    if not raw_lines:
        return None
    skip_idx = quota_block_skip_mask(raw_lines)
    # Build annotated list of non-empty lines, then inspect only the last `tail_lines`
    # so stale earlier errors cannot resurface while block/diff context stays exact.
    annotated: list[tuple[str, bool, bool]] = []
    for idx, raw_ln in enumerate(raw_lines):
        stripped = raw_ln.strip()
        if not stripped:
            continue
        is_block_skip = skip_idx[idx]
        is_nonzero_warn = False if is_block_skip else bool(_QUOTA_WARNING_NONZERO_LEFT_RE.search(stripped))
        annotated.append((stripped, is_block_skip, is_nonzero_warn))
    return match_quota_annotated_window(
        annotated, include_rate_limit=include_rate_limit, tail_lines=tail_lines,
    )


def is_quota_exhausted(text: str, *, include_rate_limit: bool = False) -> bool:
    """Return True when ``text`` indicates runner quota/credit exhaustion."""
    return detect_quota_exhausted(text, include_rate_limit=include_rate_limit) is not None


def is_model_capacity_error(text: str) -> bool:
    """Return True when exhaustion is scoped to a single model rather than an account."""
    clean = v1_driver.strip_ansi(text or "")
    return bool(_MODEL_CAPACITY_RE.search(clean))


_TIER_INDEX = {"high": 0, "mid": 1, "low": 2}
_UNKNOWN_FAMILIES = {"", "unknown", "any", "mock"}


def runner_tier(
    runner_id: str,
    profiles: dict[str, RunnerProfile] | None = None,
    *,
    stack: model_stack.ModelStack | None = None,
) -> str:
    """Return the logical tier (``high``/``mid``/``low``) for a runner slot."""
    return _runner_tier(_runner_id(runner_id), profiles, stack)


def _runner_slot_rule(base: str, stack: model_stack.ModelStack | None) -> model_stack.SlotRule | None:
    stack = stack if stack is not None else model_stack.ModelStack()
    try:
        return stack.rules().get(model_stack.canonical_slot(base))
    except Exception:
        return None


def _runner_tier(
    rid: str, profiles: dict[str, RunnerProfile] | None, stack: model_stack.ModelStack | None = None,
) -> str:
    if profiles and rid in profiles and profiles[rid].tier:
        return profiles[rid].tier
    base = rid.partition(":")[0]
    default = _BUILTINS[base][0] if base in _BUILTINS else "mid"
    stack = stack if stack is not None else model_stack.ModelStack()
    return stack.effective_slot_tier(base, default=default)


def _tier_rank(tier: str) -> int:
    return _TIER_INDEX.get(tier, len(_TIER_INDEX))


def _runner_telemetry_metrics(
    runner_id: str,
    telemetry: Mapping[str, RunnerTelemetryStats | Mapping[str, Any]] | None = None,
    *,
    profiles: dict[str, RunnerProfile] | None = None,
    stack: model_stack.ModelStack | None = None,
) -> tuple[int, float, bool]:
    """Return ``(samples, reliability, degraded)`` for a runner, preferring model telemetry."""
    profile = profiles.get(_runner_id(runner_id)) if profiles else None
    stat = _runner_telemetry_stat(runner_id, telemetry, profile, stack)
    prior = model_stack.DEFAULT_RELIABILITY_PRIOR
    if isinstance(stat, Mapping):
        return (
            int(stat.get("total", stat.get("samples", 0))),
            float(stat.get("reliability", prior)),
            bool(stat.get("degraded", False)),
        )
    if stat is not None:
        return (
            int(getattr(stat, "total", getattr(stat, "samples", 0))),
            float(getattr(stat, "reliability", prior)),
            bool(getattr(stat, "degraded", False)),
        )
    return 0, prior, False


def runner_reliability_info(
    runner_id: str,
    telemetry: Mapping[str, RunnerTelemetryStats | Mapping[str, Any]] | None = None,
    *,
    profiles: dict[str, RunnerProfile] | None = None,
    stack: model_stack.ModelStack | None = None,
) -> tuple[int, float]:
    """Return sample count and reliability, preferring telemetry for the runner's model."""
    samples, reliability, _ = _runner_telemetry_metrics(
        runner_id, telemetry, profiles=profiles, stack=stack,
    )
    return samples, reliability


def runner_is_degraded(
    runner_id: str,
    telemetry: Mapping[str, RunnerTelemetryStats | Mapping[str, Any]] | None = None,
    *,
    profiles: dict[str, RunnerProfile] | None = None,
    stack: model_stack.ModelStack | None = None,
) -> bool:
    """Return whether empirical telemetry marks a runner or its resolved model degraded."""
    _, _, degraded = _runner_telemetry_metrics(
        runner_id, telemetry, profiles=profiles, stack=stack,
    )
    return degraded


def _runner_telemetry_stat(
    runner_id: str,
    telemetry: Mapping[str, RunnerTelemetryStats | Mapping[str, Any]] | None,
    profile: RunnerProfile | None,
    stack: model_stack.ModelStack | None,
) -> RunnerTelemetryStats | Mapping[str, Any] | None:
    if not telemetry:
        return None

    rid = _runner_id(runner_id)
    base, _, explicit_model = rid.partition(":")
    model = (profile.model_id if profile else "") or explicit_model
    cli = profile.binary if profile else base
    stack = stack if stack is not None else model_stack.ModelStack()
    try:
        if (executor := stack.runner_executor(rid)) is not None:
            cli, _, rule = executor
            if not model and profile is not None:
                model, _ = stack.raw_native_default(cli)
            elif not model and rule is not None:
                resolved = stack.resolve_slot(rid, refresh=False)
                model = resolved.model_id or resolved.effective_model
    except Exception:
        # Runner aggregates can still be used when model identity is unavailable.
        pass

    stat = model_stack._lookup_model_telemetry(telemetry, cli, model, slot=rid) if cli and model else None
    if stat is None:
        stat = telemetry.get(rid)
    if stat is None:
        stat = telemetry.get(runner_id)
    return stat


def _runner_family(
    rid: str, profiles: dict[str, RunnerProfile] | None, *, stack: model_stack.ModelStack | None = None,
) -> str:
    if profiles and rid in profiles:
        return profiles[rid].model_family
    base, sep, model = rid.partition(":")
    if sep:
        return _model_family(model)
    if stack is not None and (rule := _runner_slot_rule(base, stack)) is not None:
        return rule.family
    return _BUILTINS[base][2] if base in _BUILTINS else "unknown"


def filter_quality_runners(
    candidates: Iterable[str],
    *,
    profiles: dict[str, RunnerProfile] | None = None,
    telemetry: Mapping[str, RunnerTelemetryStats | Mapping[str, Any]] | None = None,
    min_reliability: float = DEFAULT_MIN_QUALITY_RELIABILITY,
    min_samples: int = DEFAULT_MIN_RELIABILITY_SAMPLES,
    allow_low_tier: bool = False,
    explicit_runners: Iterable[str] | None = None,
    min_count: int = 0,
    min_families: int = 0,
    family_fn: Callable[[str], str] | None = None,
    tier_fn: Callable[[str], str] | None = None,
    stack: model_stack.ModelStack | None = None,
) -> list[str]:
    """Admit runners by quality, relaxing reliability and then tier to meet minima."""
    explicit_ids = {_runner_id(runner) for runner in explicit_runners or ()}
    stack = stack if stack is not None else model_stack.ModelStack()
    get_tier = tier_fn or (lambda rid: _runner_tier(rid, profiles, stack))
    get_family = family_fn or (lambda rid: _runner_family(rid, profiles, stack=stack))
    strict: list[tuple[tuple[int, int, float, int], str, str]] = []
    relaxed_reliability: list[tuple[tuple[int, int, float, int], str, str]] = []
    all_candidates: list[tuple[tuple[int, int, float, int], str, str]] = []
    seen: set[str] = set()
    for index, candidate in enumerate(candidates):
        rid = _runner_id(candidate)
        if not rid or rid in seen:
            continue
        seen.add(rid)
        tier = get_tier(rid)
        samples, reliability, degraded = _runner_telemetry_metrics(
            candidate, telemetry, profiles=profiles, stack=stack,
        )
        entry = ((_tier_rank(tier), 1 if degraded else 0, -round(reliability, 4), index), candidate, rid)
        all_candidates.append(entry)
        explicit = rid in explicit_ids
        if explicit or allow_low_tier or tier != "low":
            relaxed_reliability.append(entry)
            if explicit or not (samples >= min_samples and reliability < min_reliability):
                strict.append(entry)

    def meets_minima(entries: list[tuple[tuple[int, int, float, int], str, str]]) -> bool:
        if len(entries) < min_count:
            return False
        if min_families <= 0:
            return True
        families = {get_family(rid).strip().lower() for _, _, rid in entries}
        return len(families - _UNKNOWN_FAMILIES) >= min_families

    admitted = strict
    if not meets_minima(admitted):
        admitted = relaxed_reliability if meets_minima(relaxed_reliability) else all_candidates
    admitted.sort(key=lambda entry: entry[0])
    return [candidate for _, candidate, _ in admitted]


_LATENCY_HEALTHY_RELIABILITY = 0.70
_DEFAULT_LATENCY_PRIOR_MS = 300_000.0


def _telemetry_field(stat: Any, key: str) -> Any:
    if isinstance(stat, Mapping):
        return stat.get(key)
    return getattr(stat, key, None)


def _telemetry_has_field(stat: Any, key: str) -> bool:
    if isinstance(stat, Mapping):
        return key in stat and stat[key] is not None
    return hasattr(stat, key) and getattr(stat, key, None) is not None


def _extract_telemetry_latency_ms(stat: Any) -> float | None:
    if stat is None:
        return None
    for key, scale in (
        ("p50_duration_ms", 1.0),
        ("p50_duration_secs", 1000.0),
        ("avg_duration_ms", 1.0),
        ("avg_duration_secs", 1000.0),
        ("duration_ms", 1.0),
        ("duration_secs", 1000.0),
    ):
        raw = _telemetry_field(stat, key)
        if raw is None or isinstance(raw, bool):
            continue
        try:
            val = float(raw) * scale
        except (TypeError, ValueError, OverflowError):
            continue
        if math.isfinite(val) and val > 0.0:
            return val
    return None


def _extract_runner_routing_stats(
    candidate: str,
    rid: str,
    telemetry: Mapping[str, RunnerTelemetryStats | Mapping[str, Any]] | None,
    profiles: dict[str, RunnerProfile] | None,
    stack: model_stack.ModelStack | None,
) -> tuple[int, bool, float, bool, float | None]:
    """Return ``(samples, has_samples, reliability, degraded, latency_ms)``."""
    prior = model_stack.DEFAULT_RELIABILITY_PRIOR
    stat: Any = None
    if telemetry:
        if stack is not None or (profiles and rid in profiles):
            profile = profiles.get(rid) if profiles else None
            stat = _runner_telemetry_stat(candidate, telemetry, profile, stack)
        else:
            stat = telemetry.get(rid)
            if stat is None:
                stat = telemetry.get(candidate)
    if stat is None:
        return 0, False, prior, False, None

    has_samples = False
    samples = 0
    for skey in ("total", "samples", "count"):
        if _telemetry_has_field(stat, skey):
            raw_s = _telemetry_field(stat, skey)
            if isinstance(raw_s, bool):
                continue
            try:
                samples = max(0, int(raw_s))
                has_samples = True
                break
            except (TypeError, ValueError):
                pass

    reliability = prior
    rel_found = False
    for rkey in ("reliability", "success_rate"):
        if _telemetry_has_field(stat, rkey):
            raw_r = _telemetry_field(stat, rkey)
            if isinstance(raw_r, bool):
                continue
            try:
                val = float(raw_r)
                if math.isfinite(val):
                    reliability = max(0.0, min(1.0, val))
                    rel_found = True
                    break
            except (TypeError, ValueError, OverflowError):
                pass
    if not rel_found and samples > 0:
        for okey in ("ok_count", "successes", "passed"):
            if _telemetry_has_field(stat, okey):
                raw_o = _telemetry_field(stat, okey)
                if isinstance(raw_o, bool):
                    continue
                try:
                    ok_val = float(raw_o)
                    if math.isfinite(ok_val):
                        reliability = max(0.0, min(1.0, ok_val / float(samples)))
                        break
                except (TypeError, ValueError, OverflowError):
                    pass

    degraded = bool(_telemetry_field(stat, "degraded") or False)
    latency_ms = _extract_telemetry_latency_ms(stat)
    return samples, has_samples, reliability, degraded, latency_ms


def rank_runners_by_latency_and_complexity(
    runners: Iterable[str],
    telemetry: Mapping[str, RunnerTelemetryStats | Mapping[str, Any]] | None,
    *,
    complexity: str = "medium",
    profiles: dict[str, RunnerProfile] | None = None,
    latency_weight: bool = True,
) -> list[str]:
    """Deterministically rank runners by health, complexity tier, reliability, and latency.

    - Degraded and low-reliability runners (``reliability < 0.70`` with sufficient samples
      or explicit low score) are always ranked after healthy candidates.
    - For ``simple`` and ``medium`` complexity (with ``latency_weight=True``), healthy
      candidates favor fast and steady slots (lowest reliability-adjusted P50/avg latency).
    - For ``complex`` complexity, healthy candidates favor higher tier and higher reliability
      first, breaking ties by lower latency.
    """
    norm_complexity = str(complexity or "medium").strip().lower()
    if norm_complexity not in {"simple", "medium", "complex"}:
        norm_complexity = "medium"

    deduped: list[tuple[int, str, str]] = []
    seen: set[str] = set()
    for idx, candidate in enumerate(runners):
        rid = _runner_id(candidate)
        if not rid or rid in seen:
            continue
        seen.add(rid)
        deduped.append((idx, candidate, rid))
    if not deduped:
        return []

    needs_model_lookup = bool(
        telemetry and any((":" in str(k) or "|" in str(k)) for k in telemetry)
    )
    needs_tier_stack = any(
        not (profiles and rid in profiles and profiles[rid].tier)
        for _, _, rid in deduped
    )
    stack = model_stack.ModelStack(auto_refresh_stale=False) if (needs_model_lookup or needs_tier_stack) else None

    def _slot_tier(rid: str) -> str:
        if profiles and rid in profiles and profiles[rid].tier:
            return profiles[rid].tier
        return _runner_tier(rid, profiles, stack)

    scored: list[tuple[tuple[Any, ...], str]] = []
    for idx, candidate, rid in deduped:
        samples, has_samples, reliability, degraded, latency_ms = _extract_runner_routing_stats(
            candidate, rid, telemetry, profiles, stack,
        )
        tier_rank = _tier_rank(_slot_tier(rid))
        if degraded:
            health_band = 2
        elif reliability < _LATENCY_HEALTHY_RELIABILITY and (
            not has_samples or samples >= DEFAULT_MIN_RELIABILITY_SAMPLES
        ):
            health_band = 1
        else:
            health_band = 0

        # Ignore sub-second synthetic/mock jitter and under-sampled cold-start latencies
        # (< DEFAULT_MIN_RELIABILITY_SAMPLES) so CI timing noise or a single lucky run cannot
        # scramble slot order.
        has_sufficient_latency_samples = (
            not has_samples or samples >= DEFAULT_MIN_RELIABILITY_SAMPLES
        )
        measured_latency_ms = (
            latency_ms
            if (has_sufficient_latency_samples and latency_ms is not None and latency_ms >= 1000.0)
            else None
        )
        eff_latency_ms = measured_latency_ms if measured_latency_ms is not None else _DEFAULT_LATENCY_PRIOR_MS
        rounded_rel = round(reliability, 4)

        if norm_complexity == "complex":
            key: tuple[Any, ...] = (
                health_band,
                tier_rank,
                -rounded_rel,
                round(eff_latency_ms, 2) if latency_weight else 0.0,
                idx,
            )
        elif not latency_weight:
            key = (health_band, tier_rank, -rounded_rel, idx)
        elif health_band == 0:
            # Preserve the quality-first tier boundary on `medium` tasks: `high` and `mid`
            # slots compete on latency/reliability while `low`/other slots never jump ahead.
            tier_band = 0 if (norm_complexity == "simple" or tier_rank <= 1) else tier_rank
            expected_ms = round(eff_latency_ms / max(reliability, 0.1), 2)
            key = (0, tier_band, expected_ms, -rounded_rel, idx)
        else:
            key = (health_band, -rounded_rel, round(eff_latency_ms, 2), tier_rank, idx)

        scored.append((key, candidate))

    scored.sort(key=lambda item: item[0])
    return [candidate for _, candidate in scored]


def runner_quota_bucket(runner_id: str, profiles: dict[str, RunnerProfile] | None = None) -> str:
    """Return the quota bucket identifier for a runner slot or explicit ``cli:model``."""
    rid = _runner_id(runner_id)
    if profiles and rid in profiles and profiles[rid].quota_bucket:
        return profiles[rid].quota_bucket
    base, sep, explicit_model = rid.partition(":")
    try:
        stack = model_stack.ModelStack()
        if (executor := stack.runner_executor(rid)) is not None:
            cli, meta, rule = executor
            if cli == "omp" and not sep and rule is not None:
                return stack.resolve_slot(rid, refresh=False).quota_bucket
            return stack._quota_bucket(
                cli, explicit_model, slot_rule=None if sep else rule, executor_meta=meta,
            )
    except Exception:
        pass
    rule = model_stack.DEFAULT_SLOT_RULES.get(model_stack.canonical_slot(base))
    cli = rule.cli if rule is not None else base
    model = explicit_model if sep or rule is None else rule.fallback_model
    return model_stack.resolve_quota_bucket(cli, model, slot_rule=None if sep else rule)


def spread_runners_by_bucket(
    candidates: Iterable[str],
    profiles: dict[str, RunnerProfile] | None = None,
    *,
    preserve_tier_order: bool = True,
    stack: model_stack.ModelStack | None = None,
) -> list[str]:
    """Round-robin quota buckets in first-seen order, within each tier by default."""
    tier_buckets: dict[int, dict[str, deque[str]]] = {}
    seen: set[str] = set()
    resolved_stack = stack if stack is not None else (model_stack.ModelStack() if preserve_tier_order else None)
    for candidate in candidates:
        runner_id = _runner_id(candidate)
        if not runner_id or runner_id in seen:
            continue
        seen.add(runner_id)
        rank = _tier_rank(runner_tier(runner_id, profiles, stack=resolved_stack)) if preserve_tier_order else 0
        buckets = tier_buckets.setdefault(rank, {})
        bucket = runner_quota_bucket(runner_id, profiles)
        buckets.setdefault(bucket, deque()).append(candidate)

    ordered: list[str] = []
    for rank in sorted(tier_buckets):
        remaining = deque(tier_buckets[rank].values())
        while remaining:
            bucket_runners = remaining.popleft()
            ordered.append(bucket_runners.popleft())
            if bucket_runners:
                remaining.append(bucket_runners)
    return ordered


def _profile_cli(runner_id: str, profiles: dict[str, RunnerProfile] | None) -> str:
    profile = profiles.get(runner_id) if profiles else None
    if profile is None and profiles:
        profile = profiles.get(runner_id.partition(":")[0])
    if profile is not None and profile.binary:
        return str(profile.binary)
    return runner_id.partition(":")[0]


def prefix_affinity_rank(cli: str, family: str, *, prefer_cli: str = "", prefer_family: str = "") -> int:
    """0 is the closest prefix. Empty preferences do not change order."""
    want_cli = prefer_cli.strip().lower()
    want_family = prefer_family.strip().lower()
    if not want_cli and not want_family:
        return 0
    cli_match = bool(want_cli) and cli.strip().lower() == want_cli
    family_match = bool(want_family) and family.strip().lower() == want_family
    if want_cli and want_family:
        if cli_match and family_match:
            return 0
        if cli_match or family_match:
            return 1
        return 2
    return 0 if (cli_match or family_match) else 1


def rank_prefix_affinity(
    candidates: list[str],
    *,
    prefer_cli: str = "",
    prefer_family: str = "",
    cli_fn: Any = None,
    family_fn: Any = None,
    profiles: dict[str, RunnerProfile] | None = None,
) -> list[str]:
    """Stable reorder that prefers the same CLI and model family."""
    get_cli = cli_fn or (lambda rid: _profile_cli(_runner_id(rid), profiles))
    get_family = family_fn or (lambda rid: _runner_family(_runner_id(rid), profiles))

    def sort_key(item: tuple[int, str]) -> tuple[int, int]:
        idx, runner = item
        rid = _runner_id(runner)
        return (
            prefix_affinity_rank(
                str(get_cli(rid) or ""),
                str(get_family(rid) or ""),
                prefer_cli=prefer_cli,
                prefer_family=prefer_family,
            ),
            idx,
        )

    return [runner for _, runner in sorted(enumerate(candidates), key=sort_key)]


def rank_failover_candidates(
    failed_runner: str,
    candidates: list[str],
    *,
    tried_runners: set[str] | tuple[str, ...] = (),
    tried_buckets: set[str] | tuple[str, ...] = (),
    failed_bucket: str | None = None,
    exclude_families: set[str] | tuple[str, ...] = (),
    profiles: dict[str, RunnerProfile] | None = None,
    family_fn: Any = None,
    tier_fn: Any = None,
    bucket_fn: Any = None,
    allow_same_bucket_fallback: bool = True,
    require_known_family: bool = False,
    prefer_cli: str = "",
    prefer_family: str = "",
    cli_fn: Any = None,
) -> list[str]:
    """Rank healthy replacement runners after quota exhaustion.

    Priority:
      1. Exclude ``failed_runner``, ``tried_runners``, and ``exclude_families`` (plus
         unknown/mock families when ``require_known_family=True``).
      2. Prefer runners in a **different quota bucket** than ``failed_runner`` and
         ``tried_buckets`` (avoiding sibling slots that share the exhausted account).
      3. Prefer the same tier (``high``/``mid``/``low``), then adjacent tiers.
      4. When ``prefer_cli`` / ``prefer_family`` are set, prefer that same prefix.
      5. Preserve the input candidate order (pool / empirical reliability order).
    ``exclude_families`` remains a hard drop and is never overridden by prefix affinity.
    """
    failed_id = _runner_id(failed_runner)
    tried_set = {_runner_id(r) for r in tried_runners if r} | {failed_id}
    get_bucket = bucket_fn or (lambda r: runner_quota_bucket(r, profiles))

    failover_stack = model_stack.ModelStack() if tier_fn is None else None

    def failover_tier(rid: str) -> str:
        # Preserve v1 built-in tier alignment unless a profile tier or explicit
        # model_stack.tiers membership overrides it.
        profile = profiles.get(rid) if profiles else None
        if profile is not None and profile.tier:
            return profile.tier
        base = rid.partition(":")[0]
        canon = model_stack.canonical_slot(base)
        if failover_stack is not None:
            configured = failover_stack.configured_tiers(include_disabled=True)
            if any(canon in configured.get(t, ()) for t in ("high", "mid", "low")):
                builtin_default = _BUILTINS[base][0] if base in _BUILTINS else "mid"
                return failover_stack.effective_slot_tier(base, default=builtin_default)
        builtin = _BUILTINS.get(base)
        if builtin is not None:
            return builtin[0]
        return runner_tier(rid, profiles, stack=failover_stack)

    get_tier = tier_fn or failover_tier
    get_family = family_fn or (lambda rid: _runner_family(rid, profiles))
    get_cli = cli_fn or (lambda rid: _profile_cli(rid, profiles))
    resolved_failed_bucket = (
        str(failed_bucket).strip()
        if failed_bucket is not None
        else get_bucket(failed_id)
    )
    exhausted_buckets = {b for b in tried_buckets if b}
    if resolved_failed_bucket:
        exhausted_buckets.add(resolved_failed_bucket)
    excluded_fams = {f for f in exclude_families if f}
    failed_tier_idx = _TIER_INDEX.get(get_tier(failed_id), 1)

    scored: list[tuple[tuple[int, int, int], str]] = []
    seen: set[str] = set()
    for idx, raw in enumerate(candidates):
        rid = _runner_id(raw)
        if not rid or rid in tried_set or rid in seen:
            continue
        if rid == "mock" and failed_id != "mock":
            continue
        seen.add(rid)
        fam = get_family(rid)
        if require_known_family and fam in ("", "unknown", "mock"):
            continue
        if excluded_fams and fam in excluded_fams:
            continue
        bucket = get_bucket(rid)
        same_bucket = 1 if (bucket and bucket in exhausted_buckets) else 0
        if same_bucket and not allow_same_bucket_fallback:
            continue
        tier_dist = abs(_TIER_INDEX.get(get_tier(rid), 1) - failed_tier_idx)
        affinity = prefix_affinity_rank(
            str(get_cli(rid) or ""),
            str(fam or ""),
            prefer_cli=prefer_cli,
            prefer_family=prefer_family,
        )
        scored.append(((same_bucket, tier_dist, affinity, idx), raw))
    scored.sort(key=lambda item: item[0])
    return [raw for _, raw in scored]


def _output_bytes(value: bytes | str | None) -> bytes:
    return value.encode("utf-8", errors="replace") if isinstance(value, str) else value or b""


def _process_output(proc: subprocess.CompletedProcess | subprocess.TimeoutExpired) -> bytes:
    return _output_bytes(proc.stdout) + _output_bytes(proc.stderr)


def _kill_process_group(proc: subprocess.Popen) -> None:
    """SIGKILL the whole session started with ``start_new_session=True``."""
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except (ProcessLookupError, PermissionError, OSError):
                return
    else:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            pass
    try:
        proc.wait(timeout=1)
    except subprocess.TimeoutExpired:
        pass


def _run_abortable_shell(
    result: VerifyResult,
    command: str,
    work_dir: str,
    timeout_secs: int,
    stop_event: threading.Event | None,
    on_proc: Callable[[subprocess.Popen], None] | None,
    token_env_pool: Any = None,
) -> bytes:
    """Run a local shell in its own session and kill the group on abort or timeout."""
    token_env = ResourceManager._sre_token_env(token_env_pool)
    proc = subprocess.Popen(
        ["/bin/sh", "-c", command],
        cwd=work_dir,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=strip_sre_token_env(
            os.environ,
            extra_token_envs=(token_env,) if token_env else (),
        ),
        start_new_session=True,
    )
    try:
        if on_proc is not None:
            on_proc(proc)
    except BaseException:
        _kill_process_group(proc)
        raise
    holder: dict[str, bytes] = {}

    def _read() -> None:
        try:
            data = proc.stdout.read() if proc.stdout is not None else b""
        except Exception:
            data = b""
        holder["out"] = data or b""

    reader = threading.Thread(target=_read, daemon=True)
    reader.start()
    deadline = time.monotonic() + max(0.0, float(timeout_secs))
    aborted = False
    timed_out = False
    try:
        while proc.poll() is None:
            if stop_event is not None and stop_event.is_set():
                aborted = True
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            slice_s = min(0.15, remaining)
            if stop_event is not None:
                if stop_event.wait(slice_s):
                    aborted = True
                    break
            elif slice_s:
                time.sleep(slice_s)
        if aborted or timed_out:
            _kill_process_group(proc)
    except BaseException:
        _kill_process_group(proc)
        raise
    finally:
        reader.join(1.0)
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except OSError:
                pass
    output = holder.get("out", b"")
    if aborted:
        result.status = "error"
        result.exit_code = None
        result.failure_domain = "aborted"
    elif timed_out:
        result.status = "timeout"
        result.exit_code = None
    else:
        code = proc.returncode if proc.returncode is not None else proc.wait(timeout=1)
        result.exit_code = code
        result.status = "pass" if code == 0 else "fail"
    return output


def _write_verify_log(log_dir: Path, output: bytes) -> str:
    log_dir.mkdir(parents=True, exist_ok=True)
    log = tempfile.NamedTemporaryFile(dir=log_dir, prefix=".verify-", suffix=".tmp", delete=False)
    temporary = Path(log.name)
    path = log_dir / f"{temporary.stem[1:]}.log"
    try:
        with log:
            log.write(output)
            log.flush()
            os.fsync(log.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return str(path)


_SCP_REMOTE_RE = re.compile(
    r"^(?:[^/\s:@]+@([^/\s:@]+)|([A-Za-z0-9][A-Za-z0-9.-]*\.[A-Za-z]{2,})):(.+)$"
)
_DEFAULT_REMOTE_PORTS: dict[str, int] = {
    "http": 80,
    "https": 443,
    "ssh": 22,
    "git": 9418,
    "git+ssh": 22,
    "git+https": 443,
}
_GIT_OVERRIDE_ENV_VARS: tuple[str, ...] = (
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_COMMON_DIR",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
)


def _looks_like_git_workspace(path: Path) -> bool:
    """Fast filesystem check to skip spawning git on nonexistent or non-git directories."""
    if not path.is_dir():
        return False
    if (path / "HEAD").is_file() and (path / "config").is_file():
        return True
    cur = path
    while True:
        if (cur / ".git").exists():
            return True
        parent = cur.parent
        if parent == cur:
            return False
        cur = parent


def _normalize_git_remote_url(raw_url: str) -> tuple[str, str]:
    """Classify a git remote URL as ``('remote', canonical_id)`` or ``('local', path)``."""
    url = str(raw_url or "").strip()
    if not url:
        return "", ""

    if "://" in url:
        parsed = urlsplit(url)
        scheme = (parsed.scheme or "").lower()
        if scheme == "file":
            host = (parsed.hostname or "").lower()
            if host in ("", "localhost"):
                return "local", url2pathname(parsed.path or "")
            clean_path = url2pathname(parsed.path or "").strip("/")
            if clean_path.lower().endswith(".git"):
                clean_path = clean_path[:-4].rstrip("/")
            return "remote", f"remote:{host}/{clean_path}" if clean_path else f"remote:{host}"
        host = (parsed.hostname or "").lower()
        if not host:
            return "", ""
        try:
            port = parsed.port
        except ValueError:
            port = None
        if port is not None and port != _DEFAULT_REMOTE_PORTS.get(scheme):
            host_part = f"{host}:{port}"
        else:
            host_part = host
        clean_path = (parsed.path or "").strip("/")
        if clean_path.lower().endswith(".git"):
            clean_path = clean_path[:-4].rstrip("/")
        return "remote", f"remote:{host_part}/{clean_path}" if clean_path else f"remote:{host_part}"

    scp = _SCP_REMOTE_RE.match(url)
    if scp is not None:
        host = (scp.group(1) or scp.group(2) or "").strip().lower()
        clean_path = scp.group(3).strip().strip("/")
        if clean_path.lower().endswith(".git"):
            clean_path = clean_path[:-4].rstrip("/")
        return "remote", f"remote:{host}/{clean_path}" if clean_path else f"remote:{host}"

    return "local", url


def _git_stdout(repo_dir: str | Path, *args: str) -> str | None:
    clean_env: dict[str, str] | None = None
    if any(key in os.environ for key in _GIT_OVERRIDE_ENV_VARS):
        clean_env = {k: v for k, v in os.environ.items() if k not in _GIT_OVERRIDE_ENV_VARS}
    try:
        kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.DEVNULL,
            "timeout": 10,
            "check": False,
        }
        if clean_env is not None:
            kwargs["env"] = clean_env
        proc = subprocess.run(["git", "-C", str(repo_dir), *args], **kwargs)
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return (proc.stdout or b"").decode("utf-8", errors="replace")


def _canonical_git_repo_id(
    repo_dir: Path,
    initial_common_dir: Path,
    *,
    touched_configs: list[Path] | None = None,
) -> str:
    """Resolve a canonical repository ID consistent across worktrees and local audit clones."""
    cur_dir = repo_dir
    cur_common = initial_common_dir
    chain: list[str] = [str(cur_common)]

    for _ in range(5):
        if touched_configs is not None:
            touched_configs.append(cur_common / "config")
        origin_out = _git_stdout(cur_dir, "config", "--get", "remote.origin.url")
        origin_raw = (origin_out or "").strip()
        if not origin_raw:
            return f"gitdir:{cur_common}"

        kind, value = _normalize_git_remote_url(origin_raw)
        if kind == "remote" and value:
            return value
        if kind != "local" or not value:
            return f"gitdir:{cur_common}"

        target = Path(value).expanduser()
        if not target.is_absolute():
            toplevel = (_git_stdout(cur_dir, "rev-parse", "--show-toplevel") or "").strip()
            if toplevel:
                base_dir = Path(toplevel)
            else:
                base_dir = cur_common.parent if cur_common.name == ".git" else cur_common
            target = base_dir / target
        try:
            target_resolved = target.resolve()
        except OSError:
            return f"gitdir:{cur_common}"

        if not _looks_like_git_workspace(target_resolved):
            bare_alt = target_resolved.with_name(target_resolved.name + ".git")
            if _looks_like_git_workspace(bare_alt):
                target_resolved = bare_alt
            else:
                return f"gitdir:{cur_common}"

        next_common_out = _git_stdout(target_resolved, "rev-parse", "--git-common-dir")
        if next_common_out is None:
            return f"gitdir:{cur_common}"
        next_common_raw = next_common_out.strip()
        if not next_common_raw:
            return f"gitdir:{cur_common}"
        next_common = Path(next_common_raw)
        if not next_common.is_absolute():
            next_common = target_resolved / next_common
        try:
            next_common_resolved = next_common.resolve()
        except OSError:
            return f"gitdir:{cur_common}"

        next_key = str(next_common_resolved)
        if next_key in chain:
            cycle_nodes = chain[chain.index(next_key):]
            return f"gitdir:{min(cycle_nodes)}"
        chain.append(next_key)
        cur_dir = target_resolved
        cur_common = next_common_resolved

    return f"gitdir:{cur_common}"


_VERIFY_REPO_KEY_CACHE_LOCK = threading.Lock()
_VERIFY_REPO_KEY_CACHE: dict[str, tuple[tuple[tuple[str, tuple[int, int, int]], ...], str]] = {}
_VERIFY_REPO_KEY_CACHE_MAX = 256


def _strip_single_line_ending(text: str) -> str:
    if text.endswith("\r\n"):
        return text[:-2]
    if text.endswith("\n"):
        return text[:-1]
    return text


def _stat_identity(path: Path) -> tuple[int, int, int]:
    """Return ``(st_dev, st_ino, st_mtime_ns)`` (``(-1, -1, -1)`` when absent)."""
    try:
        st = path.stat()
        return (int(st.st_dev), int(st.st_ino), int(st.st_mtime_ns))
    except OSError:
        return (-1, -1, -1)


def _local_git_binding_paths(resolved: Path) -> list[Path]:
    """Return every walked ``.git`` candidate and binding file up to the owning repo.

    Recording absent intermediate ``subdir/.git`` paths ensures that initializing a nested
    Git repository inside a cached subdirectory immediately invalidates the cache, and
    comparing ``(st_dev, st_ino, st_mtime_ns)`` catches same-mtime file replacements.
    """
    out: list[Path] = []
    cur = resolved
    while True:
        git_entry = cur / ".git"
        out.append(git_entry)
        if git_entry.exists():
            if git_entry.is_file():
                try:
                    pointer = git_entry.read_text(encoding="utf-8", errors="replace").strip()
                except OSError:
                    pointer = ""
                if pointer.lower().startswith("gitdir:"):
                    raw_gd = pointer.split(":", 1)[1].strip()
                    gd = Path(raw_gd)
                    if not gd.is_absolute():
                        gd = (cur / gd).resolve()
                    out.append(gd / "commondir")
            break
        if (cur / "HEAD").is_file() and (cur / "config").is_file():
            out.append(cur / "HEAD")
            out.append(cur / "config")
            break
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    return out


def _verify_repo_key_stamps_fresh(stamps: tuple[tuple[str, tuple[int, int, int]], ...]) -> bool:
    return bool(stamps) and all(_stat_identity(Path(p)) == expected for p, expected in stamps)


def canonical_verify_repo_key(work_dir: str) -> str:
    """Return a stable canonical repo+subdir identifier for ``verify_cache``.

    Produces the same key across linked git worktrees and temporary local audit clones
    of the same repository while isolating distinct repositories and monorepo
    subdirectories (preserving legitimate whitespace/special characters in path names).
    Falls back to ``str(Path(work_dir).resolve())`` for non-git paths.
    """
    resolved = Path(work_dir).resolve()
    if not _looks_like_git_workspace(resolved):
        return str(resolved)
    resolved_key = str(resolved)
    with _VERIFY_REPO_KEY_CACHE_LOCK:
        cached = _VERIFY_REPO_KEY_CACHE.get(resolved_key)
    if cached is not None and _verify_repo_key_stamps_fresh(cached[0]):
        return cached[1]
    common_out = _git_stdout(resolved, "rev-parse", "--git-common-dir")
    if common_out is None:
        return resolved_key
    common_raw = _strip_single_line_ending(common_out)
    if not common_raw:
        return resolved_key
    prefix_out = _git_stdout(resolved, "rev-parse", "--show-prefix")
    if prefix_out is None:
        return resolved_key
    rel_prefix = _strip_single_line_ending(prefix_out).rstrip("/")
    common_path = Path(common_raw)
    if not common_path.is_absolute():
        common_path = resolved / common_path
    try:
        common_resolved = common_path.resolve()
    except OSError:
        return resolved_key
    touched_configs: list[Path] = []
    repo_id = _canonical_git_repo_id(resolved, common_resolved, touched_configs=touched_configs)
    encoded = json.dumps([repo_id, rel_prefix], ensure_ascii=False, separators=(",", ":"))
    binding_paths = _local_git_binding_paths(resolved)
    stamps = tuple(
        (str(p), _stat_identity(p))
        for p in dict.fromkeys([*binding_paths, common_resolved, *touched_configs])
    )
    with _VERIFY_REPO_KEY_CACHE_LOCK:
        if len(_VERIFY_REPO_KEY_CACHE) >= _VERIFY_REPO_KEY_CACHE_MAX:
            _VERIFY_REPO_KEY_CACHE.pop(next(iter(_VERIFY_REPO_KEY_CACHE)))
        _VERIFY_REPO_KEY_CACHE[resolved_key] = (stamps, encoded)
    return encoded


def _verify_cache_cwd_key(work_dir: str) -> str:
    """Stable cache dimension for the canonical repository and relative working directory."""
    return hashlib.sha256(canonical_verify_repo_key(work_dir).encode("utf-8")).hexdigest()


def _pool_eligible_remote_hosts(
    pool: Any = None,
    pool_cfg: Mapping[str, Any] | None = None,
) -> set[str] | None:
    """Return known eligible remote host aliases (lowercased) when available, else None."""
    if pool is not None:
        list_nodes = getattr(pool, "list_nodes", None)
        if callable(list_nodes):
            try:
                nodes = list_nodes()
            except Exception:
                nodes = None
            if isinstance(nodes, (list, tuple)):
                return {
                    str(getattr(node, "host_alias", "")).strip().lower()
                    for node in nodes
                    if isinstance(getattr(node, "host_alias", None), str)
                    and getattr(node, "host_alias", "").strip()
                    and str(getattr(node, "host_alias", "")).strip().lower() != "local"
                    and getattr(node, "online", True)
                }
    if isinstance(pool_cfg, Mapping):
        raw_hosts = [str(h).strip().lower() for h in (pool_cfg.get("hosts") or ()) if str(h).strip()]
        if raw_hosts:
            return {h for h in raw_hosts if h != "local"}
    return None


def _verify_cache_env_key(
    fingerprint: str,
    *,
    remote_host: str = "",
    required_capabilities: Sequence[str] = (),
    pool_cfg: Mapping[str, Any] | None = None,
    fleet_hosts: Iterable[str] | None = None,
) -> str:
    """Scope verify_cache by execution target so local and remote never cross."""
    target = str(remote_host or "").strip().lower()
    if not target or target == "local":
        return hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()
    caps = ",".join(sorted({str(c).strip().lower() for c in required_capabilities if str(c).strip()}))
    pool_sig = ""
    if target == "auto":
        if fleet_hosts is not None:
            pool_sig = "\0fleet:" + ",".join(sorted({str(h).strip().lower() for h in fleet_hosts if str(h).strip()}))
        elif isinstance(pool_cfg, Mapping):
            hosts = ",".join(sorted({str(h).strip().lower() for h in (pool_cfg.get("hosts") or ()) if str(h).strip()}))
            excludes = ",".join(sorted({str(h).strip().lower() for h in (pool_cfg.get("exclude_hosts") or ()) if str(h).strip()}))
            if hosts or excludes:
                pool_sig = f"\0pool:{hosts}\0excl:{excludes}"
    return hashlib.sha256(f"{fingerprint}\0v2\0remote:{target}\0{caps}{pool_sig}".encode("utf-8")).hexdigest()


def _verify_cache_hit_valid(
    cached: Any,
    *,
    offload: bool,
    preferred_host: str,
    eligible_hosts: set[str] | None = None,
) -> bool:
    """Validate cached verify row against target scope, rejecting mixed or foreign-fleet rows."""
    if cached is None or getattr(cached, "status", "") != "pass":
        return False
    hosts = [item.strip().lower() for item in (getattr(cached, "host", "") or "local").split(",") if item.strip()]
    if not offload:
        return hosts == ["local"]
    if not hosts or "local" in hosts:
        return False
    req = (preferred_host or "auto").strip().lower() or "auto"
    if req != "auto":
        return all(host == req for host in hosts)
    if eligible_hosts is not None:
        return all(host in eligible_hosts for host in hosts)
    return True


def _verify_cache_store_env_key(
    result_host: str,
    *,
    local_env_key: str,
    requested_host: str,
    fingerprint: str,
    required_capabilities: Sequence[str] = (),
    pool_cfg: Mapping[str, Any] | None = None,
    fleet_hosts: Iterable[str] | None = None,
) -> str:
    """Return the cache env_key matching where verification actually ran, or '' to skip caching."""
    hosts = [item.strip().lower() for item in (result_host or "local").split(",") if item.strip()]
    if not hosts or hosts == ["local"]:
        return local_env_key
    if "local" in hosts:
        # Mixed local + remote shard execution must not be cached as remote or pure-local evidence.
        return ""
    req = (requested_host or "auto").strip().lower() or "auto"
    if req == "auto":
        return _verify_cache_env_key(
            fingerprint, remote_host="auto", required_capabilities=required_capabilities,
            pool_cfg=pool_cfg, fleet_hosts=fleet_hosts,
        )
    if all(host == req for host in hosts):
        return _verify_cache_env_key(
            fingerprint, remote_host=req, required_capabilities=required_capabilities, pool_cfg=pool_cfg,
        )
    # Failover ran on a different single remote host: credit that actual host, never the requested one.
    unique = list(dict.fromkeys(hosts))
    if len(unique) == 1:
        return _verify_cache_env_key(
            fingerprint, remote_host=unique[0], required_capabilities=required_capabilities, pool_cfg=pool_cfg,
        )
    return ""


def _clean_git_tree_sha(
    work_dir: str,
    subject_sha: str = "",
    *,
    _resolved: dict[str, str] | None = None,
) -> str:
    """Return the verified commit's tree SHA (HEAD^{tree} only when worktree is clean).

    When ``_resolved`` is supplied, also populates ``commit`` and ``head`` from the same
    atomic ``git rev-parse`` invocation so moving refs cannot drift before remote checkout.
    """
    subject = (subject_sha or "").strip()
    if subject and subject.lower() != "head":
        if subject.startswith("-") or remote_checkout_ignores_dirty_edits(work_dir, subject):
            return ""
        try:
            # Resolve the mutable ref ONCE to an immutable commit SHA, then derive its tree from that SHA.
            commit_proc = subprocess.run(
                ["git", "-C", work_dir, "rev-parse", "--verify", "--end-of-options", f"{subject}^{{commit}}"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=30, check=False,
            )
            if commit_proc.returncode != 0:
                return ""
            commit_sha = (commit_proc.stdout or b"").decode("utf-8", errors="replace").strip().lower()
            if not re.fullmatch(r"[0-9a-f]{40,64}", commit_sha):
                return ""
            tree_proc = subprocess.run(
                ["git", "-C", work_dir, "rev-parse", f"{commit_sha}^{{tree}}", "HEAD^{commit}"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=30, check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return ""
        if tree_proc.returncode != 0:
            return ""
        lines = [line.strip().lower() for line in (tree_proc.stdout or b"").decode("utf-8", errors="replace").splitlines() if line.strip()]
        if len(lines) != 2 or not all(re.fullmatch(r"[0-9a-f]{40,64}", line) for line in lines):
            return ""
        tree_sha, head_sha = lines
        if _resolved is not None:
            _resolved["commit"] = commit_sha
            _resolved["head"] = head_sha
        return tree_sha
    try:
        status = subprocess.run(
            ["git", "-C", work_dir, "status", "--porcelain"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=30, check=False,
        )
        head_proc = subprocess.run(
            ["git", "-C", work_dir, "rev-parse", "--verify", "HEAD^{commit}"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=30, check=False,
        )
        if status.returncode != 0 or head_proc.returncode != 0 or (status.stdout or b"").strip():
            return ""
        head_sha = (head_proc.stdout or b"").decode("utf-8", errors="replace").strip().lower()
        if not re.fullmatch(r"[0-9a-f]{40,64}", head_sha):
            return ""
        tree_proc = subprocess.run(
            ["git", "-C", work_dir, "rev-parse", "--verify", f"{head_sha}^{{tree}}"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=30, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    if tree_proc.returncode != 0:
        return ""
    tree_sha = (tree_proc.stdout or b"").decode("utf-8", errors="replace").strip().lower()
    if not re.fullmatch(r"[0-9a-f]{40,64}", tree_sha):
        return ""
    if _resolved is not None:
        _resolved["commit"] = head_sha
        _resolved["head"] = head_sha
    return tree_sha


def _remote_free_slots(pool: Any) -> int:
    """Count free remote slots. One host with several slots is enough to shard."""
    list_nodes = getattr(pool, "list_nodes", None)
    if not callable(list_nodes):
        return 0
    try:
        nodes = list_nodes()
    except Exception:
        return 0
    if not isinstance(nodes, (list, tuple)):
        return 0
    total = 0
    for node in nodes:
        if getattr(node, "online", True) is False:
            continue
        if str(getattr(node, "host_alias", "") or "").lower() == "local":
            continue
        try:
            free = int(getattr(node, "max_slots", 1)) - int(getattr(node, "active_slots", 0))
        except (TypeError, ValueError):
            continue
        if free > 0:
            total += free
    return total


class ResourceManager:
    """Unified L3 compute resources manager with health-gated runner admission."""

    def __init__(
        self,
        ledger: Ledger,
        *,
        health_ttl_secs: float = 300.0,
        auto_adapt: bool = False,
        model_stack_instance: model_stack.ModelStack | None = None,
        unified_cursor_override: bool | None = None,
        cursor_supports_effort_override: bool | None = None,
    ):
        self.ledger = ledger
        self.health_ttl_secs = health_ttl_secs
        self.auto_adapt = auto_adapt
        self._model_stack = (
            model_stack_instance
            if model_stack_instance is not None
            else model_stack.ModelStack(auto_refresh_stale=not bool(os.environ.get("HFLOW_WORKER")))
        )
        self._unified_cursor_override = unified_cursor_override
        self._cursor_supports_effort_override = cursor_supports_effort_override

    def _is_unified_cursor(self, binary: str) -> bool:
        if self._unified_cursor_override is not None:
            return bool(self._unified_cursor_override)
        return v1_driver.cursor_agent_is_unified(binary)

    def _stack(self) -> model_stack.ModelStack:
        return self._model_stack

    def _telemetry(self, *, group_by: str = "runner") -> dict[str, Any]:
        summarize = getattr(self.ledger, "summarize_runner_telemetry", None)
        if not callable(summarize):
            return {}
        try:
            return summarize(group_by=group_by) or {}
        except Exception:
            return {}

    def _model_telemetry(self, *, include_runners: bool = False) -> dict[str, Any]:
        telemetry = {
            **(self._telemetry() if include_runners else {}),
            **{key: stat for key, stat in self._telemetry(group_by="model").items() if ":" in key},
        }
        # Older ledgers return runner aggregates for unrecognized grouping modes.
        scoped = {key: stat for key, stat in self._telemetry(group_by="slot_model").items() if "|" in key}
        telemetry.update(scoped)
        for key, stat in scoped.items():
            slot, _, model_key = key.partition("|")
            if ":" not in slot:
                telemetry.setdefault(f"{model_stack.canonical_slot(slot)}|{model_key}", stat)
                telemetry.setdefault(f"{_runner_id(slot)}|{model_key}", stat)
        return telemetry

    def _telemetry_rank_key(
        self,
        profile: RunnerProfile,
        index: int,
        telemetry: dict[str, Any],
        *,
        quality_gate: bool = False,
    ) -> tuple[int, float, int]:
        stack = self._stack()
        prior = model_stack.DEFAULT_RELIABILITY_PRIOR
        if quality_gate:
            stat = _runner_telemetry_stat(profile.id, telemetry, profile, stack)
        else:
            executor = stack.runner_executor(profile.id)
            cli = executor[0] if executor is not None else profile.binary
            model = profile.model_id
            if not model and executor is not None and (catalog := stack.catalog(refresh=False)) is not None:
                if (entry := catalog.cli_entry(cli)) is not None:
                    model = entry.default_model
            if model:
                stat = model_stack._lookup_model_telemetry(telemetry, cli, model, slot=profile.id)
            else:
                stat = telemetry.get(profile.id)
        if stat is None:
            return (0, -prior, index)
        if isinstance(stat, Mapping):
            degraded = bool(stat.get("degraded", False))
            reliability = float(stat.get("reliability", prior))
        else:
            degraded = bool(getattr(stat, "degraded", False))
            reliability = float(getattr(stat, "reliability", prior))
        return (1 if degraded else 0, -round(reliability, 4), index)

    def _profile(self, runner_id: str) -> RunnerProfile | None:
        stack = self._stack()
        return self._configured_profile(runner_id, stack, stack.runner_executor(runner_id))

    def _configured_profile(
        self,
        runner_id,
        stack,
        executor,
        *,
        host_ids: tuple[str, ...] = ("local",),
        attempt_id: str | None = None,
        resolved_out: list[model_stack.ResolvedSlot] | None = None,
    ) -> RunnerProfile | None:
        name, explicit, model = runner_id.partition(":")
        base = "cursor-mid" if name in {"cursor", "cursor-agent"} else name
        if runner_id == "mock":
            return RunnerProfile(
                id=runner_id, adapter="mock", binary=v1_driver.RUNNERS["mock"]["bin"],
                model_id="", model_family="mock", tier="low", quota_bucket="mock",
                interactive=False, supports_add_dir=False, supports_readonly=True,
            )
        if executor is None or (explicit and (
            (base in _BUILTINS and base not in _DYNAMIC_BASES)
            or not model or model.startswith("-")
        )):
            return None
        cli, meta, rule = executor
        if not meta["enabled"]:
            return None
        if model_stack.executor_args_model_override_reason(
            cli,
            meta,
            config=stack._config(),
            hflow_home=stack._hflow_home_override(),
        ):
            return None
        if explicit and stack.disabled_model_reason(cli, model):
            return None
        provider_governed = _provider_governed_slot(runner_id, executor)
        tier, default_model, family = _BUILTINS.get(
            base, ("mid", "", meta["default_family"]),
        )
        if cli == "grok" and rule is not None and not explicit and rule.slot != "grok" and (
            (rule.family and rule.family not in ("grok", "unknown"))
            or (rule.fallback_model and stack.is_disallowed_grok_model(rule.fallback_model))
        ):
            return None
        pin_slot = rule.slot if rule is not None else base
        has_pin = (not explicit) and bool(v1_driver.slot_pin_model(stack, pin_slot))
        configured_slot = rule is not None and rule != model_stack.DEFAULT_SLOT_RULES.get(rule.slot)
        has_exec_policy = bool(meta.get("disabled_models") or stack._global_exclude_patterns())
        if configured_slot and not explicit:
            tier, default_model, family = rule.tier, rule.fallback_model, rule.family
        tier = stack.effective_slot_tier(base, default=tier)
        if family in ("", "unknown", "any"):
            family = (
                "unknown"
                if (rule is not None and (rule.family or "").strip().lower() == "any")
                else meta["default_family"]
            )
        binary = str(meta["bin"] or cli)
        unified_cursor = cli == "cursor-agent" and self._is_unified_cursor(binary)
        readonly = meta["supports_readonly"]
        if readonly is None:
            readonly = not unified_cursor if cli == "cursor-agent" else bool(rule and rule.readonly_capable)
        add_dir = meta["supports_add_dir"]
        if add_dir is None:
            add_dir = cli == "cursor-agent" and not unified_cursor
        has_model_flag = bool(str(meta.get("model_flag") or "").strip())
        effective_model = ""
        if cli != "grok" and has_model_flag and (self.auto_adapt or configured_slot or has_pin or provider_governed or has_exec_policy) and not explicit and rule is not None:
            try:
                resolved = stack.resolve_slot(
                    base,
                    telemetry=self._model_telemetry(),
                    refresh=False,
                    unified_cursor=unified_cursor if cli == "cursor-agent" else None,
                    attempt_id=attempt_id,
                )
                if resolved.source == "unavailable":
                    return None
                if has_model_flag and (eff_canary := model_stack.effective_canary_rule(stack, rule, resolved=resolved)) is not None:
                    resolved, _ = v1_driver.resolve_canary_backoff_fallback(
                        stack, base, cli, eff_canary, resolved, self.ledger, host_ids=host_ids,
                    )
                if resolved_out is not None:
                    resolved_out.append(resolved)
                if configured_slot or provider_governed:
                    model = resolved.model_id
                elif cli == "cursor-agent":
                    model = resolved.model_id or v1_driver.resolve_cursor_model(base, unified=unified_cursor)
                else:
                    model = resolved.model_id or default_model
                effective_model = resolved.effective_model
                if resolved.model_family:
                    family = "unknown" if resolved.model_family.strip().lower() == "any" else resolved.model_family
            except Exception:
                if provider_governed:
                    return None
                if cli == "cursor-agent" and not configured_slot:
                    model = v1_driver.resolve_cursor_model(base, unified=unified_cursor)
                else:
                    model = default_model
        elif (has_model_flag or cli == "omp") and cli == "cursor-agent" and not explicit:
            model = v1_driver.resolve_cursor_model(base, unified=unified_cursor)
            if not model and base in v1_driver.CURSOR_TIER_MODELS:
                return None
        elif not explicit:
            model = (os.environ.get("HFLOW_AGY_MODEL", "").strip() if cli == "agy" else default_model) if has_model_flag else ""
        if cli == "grok":
            if not has_model_flag:
                native_grok, _ = stack.raw_native_default("grok")
                if not native_grok or stack.is_disallowed_grok_model(native_grok):
                    return None
            elif not explicit:
                try:
                    resolved_grok = stack.resolve_slot(
                        base, telemetry=self._model_telemetry(), refresh=False, attempt_id=attempt_id,
                    )
                    if resolved_grok.source == "unavailable":
                        return None
                    if rule is not None and (eff_grok := model_stack.effective_canary_rule(stack, rule, resolved=resolved_grok)) is not None:
                        resolved_grok, _ = v1_driver.resolve_canary_backoff_fallback(
                            stack, base, cli, eff_grok, resolved_grok, self.ledger, host_ids=host_ids,
                        )
                    if resolved_out is not None:
                        resolved_out.append(resolved_grok)
                    resolved_model = resolved_grok.model_id
                    effective_model = resolved_grok.effective_model or resolved_model
                    if resolved_grok.model_family:
                        family = "unknown" if resolved_grok.model_family.strip().lower() == "any" else resolved_grok.model_family
                except Exception:
                    resolved_model = ""
                model = resolved_model or default_model or model_stack.GROK_CLI_FALLBACK_MODEL
        if not explicit and has_model_flag:
            cat_chk = stack.catalog(refresh=False)
            cat_entry = cat_chk.cli_entry(cli) if cat_chk is not None else None
            if (
                cat_entry is not None
                and cat_entry.ok
                and not cat_entry.snapshot_unconfirmed
                and not cat_entry.models
                and not cat_entry.default_model
            ):
                return None
        else:
            cat_entry = None
        if has_model_flag and base == "cursor-glm" and not explicit and not configured_slot and unified_cursor and _model_family(model) != "glm":
            # Keep the legacy GLM tier on a GLM family model before policy checks.
            model = "glm-5.2-high"
        if has_model_flag and cli == "cursor-agent" and not explicit and base in v1_driver.CURSOR_TIER_MODELS:
            candidate_model = model or effective_model
            if not candidate_model or stack.disabled_model_reason(cli, candidate_model):
                return None
            if rule is not None:
                cat_match = (
                    model_stack._find_catalog_model(cat_entry.models, candidate_model)
                    if cat_entry is not None
                    else None
                )
                cand_provider = cat_match.provider if cat_match is not None else ""
                if not model_stack._provider_allowed(rule, candidate_model, cand_provider):
                    return None
        if cli == "grok" and model and stack.is_disallowed_grok_model(model):
            return None
        if not has_model_flag:
            if cli == "omp" and v1_driver._omp_slot_requires_model(cli, rule, base):
                return None
            if v1_driver.native_default_block_reason(stack, cli, base, rule, explicit=explicit):
                return None
        if cli == "omp" and not explicit and v1_driver._omp_slot_requires_model(cli, rule, base):
            if not (model or effective_model) or (model and not has_model_flag):
                return None
        if provider_governed:
            if cli != "omp" and has_model_flag and not (model or effective_model):
                return None

        local_only_hosts = tuple(h for h in host_ids if h == "local")
        remote_only_launch = bool(host_ids) and not local_only_hosts
        if not has_model_flag or (not explicit and not model):
            # When `--model` is not passed on argv (empty `model_flag` or native slot),
            # expose the actual local native default's family and omit un-sent model_id
            # so heterogeneous routing and remote telemetry never attribute un-sent canary or stale default families.
            native_mid, _ = ("", "") if remote_only_launch else stack.raw_native_default(cli)
            rule_is_any = rule is not None and (rule.family or "").strip().lower() == "any"
            if remote_only_launch:
                family = "unknown"
            else:
                if rule_is_any:
                    default_fam = "unknown"
                elif not has_model_flag:
                    default_fam = str(meta.get("default_family") or "unknown")
                else:
                    default_fam = str(family or meta.get("default_family") or "unknown")
                family = stack.native_model_family(cli, native_mid, default_family=default_fam)
            model = ""
            effective_model = native_mid
        elif explicit or (cli == "agy" and model):
            # Explicit cli:model ids such as claude:sonnet are catalog aliases. The
            # leaf name "sonnet" is Claude, but a proxy binding may be openai or glm.
            resolved_family = ""
            if explicit:
                try:
                    resolved = stack.resolve_slot(runner_id, refresh=False)
                except Exception:
                    resolved = None
                else:
                    resolved_family = str(getattr(resolved, "model_family", "") or "").strip().lower()
            family = stack.model_effective_family(
                cli,
                model,
                catalog_family=resolved_family,
                default_family=family if cli not in {"cursor-agent", "omp", "grok"} else "unknown",
            )
        quota_slot_rule = None if (explicit or (remote_only_launch and not model and cli == "omp")) else rule
        if remote_only_launch and cli == "omp" and not model_stack._provider_domain(model):
            quota = model_stack.resolve_quota_bucket(
                cli, model, slot_rule=quota_slot_rule, executor_meta=meta,
            )
        else:
            quota = stack._quota_bucket(
                cli, model or effective_model, slot_rule=quota_slot_rule, executor_meta=meta,
            )
        return RunnerProfile(
            id=runner_id,
            adapter="headless",
            binary=binary,
            model_id=model,
            model_family=family,
            tier=tier,
            quota_bucket=quota,
            structured_output=meta["builtin"],
            supports_add_dir=bool(add_dir),
            supports_readonly=bool(readonly),
        )

    def _runner_ids(self) -> list[str]:
        stack = self._stack()
        disabled = stack.disabled_slots()
        candidates = list(dict.fromkeys([
            *_BUILTINS,
            *map(_runner_id, stack.rules()),
            *map(_runner_id, stack.executors()),
        ]))
        return [
            rid for rid in candidates
            if rid == "mock" or ":" in rid or model_stack.canonical_slot(rid) not in disabled
        ]

    def builtin_profiles(self) -> dict[str, RunnerProfile]:
        return {runner_id: profile for runner_id in self._runner_ids()
                if (profile := self._profile(runner_id)) is not None}

    def _store_failure(
        self, runner_id: str, reason: str, host_id: str, domain: str, status: str, seconds: int,
    ) -> RunnerHealth:
        now = time.time()
        health = RunnerHealth(
            runner_id, host_id, status, domain, reason[-4000:], now, now + seconds if seconds else 0.0,
        )
        self.ledger.upsert_runner_health(health)
        return health

    def _canary_scoped_health_key(
        self,
        runner_id: str,
        model_id: str,
        *,
        policy: str | None = None,
        stack: model_stack.ModelStack | None = None,
        executor: Any = None,
    ) -> str | None:
        """Return a model-scoped health key (``cli:model``) for canary or mismatched-model failures."""
        rid = _runner_id(runner_id)
        target_model = str(model_id or "").strip()
        if not rid:
            return None
        try:
            st = stack or self._stack()
            ex = executor if executor is not None else st.runner_executor(rid)
        except Exception:
            return None
        if ex is None:
            return None
        cli, _, rule = ex
        if ":" in rid:
            explicit_model = rid.split(":", 1)[1].strip() or target_model
            if not explicit_model:
                return None
            if cli == "omp" and "/" in explicit_model:
                try:
                    cat = st.catalog(refresh=False)
                    entry = cat.cli_entry(cli) if cat is not None else None
                    if entry is not None and entry.models:
                        now = time.time()
                        known_ids = st.known_catalog_model_ids(cli) | {m.model_id.lower() for m in entry.models}
                        live = [
                            m for m in model_stack._find_catalog_models(
                                entry.models, explicit_model, cli=cli, known_model_ids=known_ids,
                            )
                            if not model_stack._is_retired_model(m, now)
                        ]
                        if len(live) == 1:
                            explicit_model = live[0].model_id
                except Exception:
                    pass
            return f"{cli}:{explicit_model}"
        if not target_model:
            return None
        if str(policy or "").strip().lower() == "canary":
            return f"{cli}:{target_model}"
        if rule is None:
            return None
        try:
            pinned_model = str(v1_driver.slot_pin_model(st, rule.slot) or "").strip()
        except Exception:
            pinned_model = ""
        cursor_unified = (
            self._is_unified_cursor(str(ex[1].get("bin") or cli))
            if cli == "cursor-agent"
            else None
        )
        if model_stack.effective_canary_rule(st, rule, unified_cursor=cursor_unified) is not None:
            return f"{cli}:{target_model}"
        # Late failure from an older/canary model after the slot was pinned to a different model:
        # isolate backoff to the failing model so the newly pinned stable model stays admitted.
        if pinned_model and pinned_model != target_model:
            return f"{cli}:{target_model}"
        return None

    def _is_canary_slot(self, runner_id: str, stack: model_stack.ModelStack, executor: Any) -> bool:
        if ":" in runner_id or executor is None or executor[2] is None:
            return False
        cli, meta, rule = executor
        cursor_unified = self._is_unified_cursor(str(meta.get("bin") or cli)) if cli == "cursor-agent" else None
        return model_stack.effective_canary_rule(stack, rule, unified_cursor=cursor_unified) is not None

    def _runner_bucket_for_cooldown(
        self,
        runner_id: str,
        *,
        profile: RunnerProfile | None = None,
    ) -> str:
        if profile is not None and profile.quota_bucket:
            return str(profile.quota_bucket).strip()
        rid = _runner_id(runner_id)
        if not rid or rid == "mock":
            return ""
        base, sep, explicit_model = rid.partition(":")
        try:
            stack = self._stack()
            if (executor := stack.runner_executor(rid)) is not None:
                cli, meta, rule = executor
                if cli == "omp" and not sep and rule is not None:
                    return str(stack.resolve_slot(rid, refresh=False).quota_bucket or "").strip()
                return str(
                    stack._quota_bucket(
                        cli, explicit_model, slot_rule=None if sep else rule, executor_meta=meta,
                    ) or ""
                ).strip()
        except Exception:
            pass
        return str(runner_quota_bucket(rid) or "").strip()

    def _active_bucket_quota_cooldown(
        self,
        runner_id: str,
        *,
        host_id: str = "local",
        profile: RunnerProfile | None = None,
        now: float | None = None,
        health_rows: Sequence[RunnerHealth] | None = None,
        bucket_cache: dict[str, str] | None = None,
    ) -> RunnerHealth | None:
        """Return an active cross-run quota cooldown inherited from a sibling slot in the same bucket."""
        if health_rows is not None:
            rows = list(health_rows)
        else:
            list_fn = getattr(self.ledger, "list_runner_health", None)
            if not callable(list_fn):
                return None
            try:
                rows = list_fn(host_id=host_id)
            except TypeError:
                try:
                    rows = [h for h in list_fn() if getattr(h, "host_id", "local") == host_id]
                except Exception:
                    return None
            except Exception:
                return None
        if not rows:
            return None
        target_id = _runner_id(runner_id)
        check_now = time.time() if now is None else float(now)

        def _is_model_scoped(health_row: RunnerHealth) -> bool:
            # Explicit `cli:model` keys (e.g. canary or single-model backoff) are model-scoped
            # and must not poison sibling models or fallback slots in the same quota bucket.
            row_id = str(getattr(health_row, "runner_id", "") or "").strip()
            if ":" in row_id:
                return True
            reason_text = str(getattr(health_row, "reason", "") or "")
            matched = detect_quota_exhausted(reason_text)
            return is_model_capacity_error(matched if matched is not None else reason_text)

        active_quota = [
            h for h in rows
            if getattr(h, "failure_domain", "") == "quota_exhausted"
            and _runner_id(str(getattr(h, "runner_id", "") or "")) != target_id
            and v1_driver.is_health_in_active_backoff(h, now=check_now)
            and not _is_model_scoped(h)
        ]
        if not active_quota:
            return None
        if bucket_cache is not None and target_id in bucket_cache:
            target_bucket = bucket_cache[target_id]
        else:
            target_bucket = self._runner_bucket_for_cooldown(target_id, profile=profile)
            if bucket_cache is not None:
                bucket_cache[target_id] = target_bucket
        if not target_bucket or target_bucket == "mock":
            return None
        active_quota.sort(key=lambda h: float(getattr(h, "retry_after", 0.0) or 0.0), reverse=True)
        for health in active_quota:
            src_id = _runner_id(str(health.runner_id))
            if bucket_cache is not None and src_id in bucket_cache:
                source_bucket = bucket_cache[src_id]
            else:
                source_bucket = self._runner_bucket_for_cooldown(str(health.runner_id))
                if bucket_cache is not None:
                    bucket_cache[src_id] = source_bucket
            if source_bucket and source_bucket == target_bucket:
                return RunnerHealth(
                    runner_id=target_id,
                    host_id=host_id,
                    status="blocked",
                    failure_domain="quota_exhausted",
                    reason=(
                        f"Quota bucket '{target_bucket}' in active cooldown "
                        f"(from {health.runner_id}): {health.reason}"
                    )[:4000],
                    checked_at=float(health.checked_at or check_now),
                    retry_after=float(health.retry_after or 0.0),
                )
        return None

    def probe_runner_health(self, runner_id: str, *, force: bool = False) -> RunnerHealth:
        return self._probe_runner_health(runner_id, force=force, profile=None)

    def _probe_runner_health(
        self,
        runner_id: str,
        *,
        force: bool = False,
        profile: RunnerProfile | None = None,
    ) -> RunnerHealth:
        runner_id = _runner_id(runner_id)
        stack = self._stack()
        if ":" not in runner_id and runner_id != "mock" and model_stack.canonical_slot(runner_id) in stack.disabled_slots():
            return self._store_failure(
                runner_id, f"Slot {runner_id} disabled in config", "local", "config", "blocked", 0,
            )
        executor = stack.runner_executor(runner_id)
        if executor is not None and not executor[1]["enabled"]:
            return self._store_failure(
                runner_id, f"Executor {executor[0]} disabled in config", "local", "config", "blocked", 0,
            )
        if executor is not None:
            if extra_block := model_stack.executor_args_model_override_reason(
                executor[0],
                executor[1],
                config=stack._config(),
                hflow_home=stack._hflow_home_override(),
            ):
                return self._store_failure(runner_id, extra_block, "local", "config", "blocked", 0)
        if ":" in runner_id and executor is not None:
            disabled_reason = v1_driver.runner_model_block_reason(
                stack, executor[0], runner_id.split(":", 1)[1],
            )
            if disabled_reason:
                return self._store_failure(runner_id, disabled_reason, "local", "config", "blocked", 0)
        has_model_flag = bool(executor is not None and str(executor[1].get("model_flag") or "").strip())
        if executor is not None and not has_model_flag:
            if native_block := v1_driver.native_default_block_reason(
                stack, executor[0], runner_id.split(":", 1)[0], executor[2], explicit=(":" in runner_id),
            ):
                return self._store_failure(runner_id, native_block, "local", "config", "blocked", 0)
        is_canary = self._is_canary_slot(runner_id, stack, executor)
        has_pin = (
            ":" not in runner_id
            and executor is not None
            and executor[2] is not None
            and bool(v1_driver.slot_pin_model(stack, executor[2].slot))
        )
        rule_chk = executor[2] if executor is not None else None
        has_slot_policy = bool(
            executor is not None
            and ":" not in runner_id
            and (
                _provider_governed_slot(runner_id, executor)
                or v1_driver._omp_slot_requires_model(
                    executor[0], rule_chk, model_stack.canonical_slot(runner_id),
                )
                or bool(executor[1].get("disabled_models"))
                or bool(stack._global_exclude_patterns())
                or bool(stack.explicit_slot_exclude_patterns(rule_chk))
            )
        )
        if profile is None and (has_slot_policy or is_canary or has_pin):
            profile = self._configured_profile(runner_id, stack, executor)
            if profile is None and has_slot_policy:
                if _provider_governed_slot(runner_id, executor) and executor[0] == "omp":
                    msg = f"No OMP model meets the provider policy for '{runner_id}'"
                elif v1_driver._omp_slot_requires_model(
                    executor[0], rule_chk, model_stack.canonical_slot(runner_id),
                ):
                    msg = f"No model available for OMP slot '{runner_id}'"
                else:
                    msg = f"No eligible model meets the configured policy for '{runner_id}'"
                return self._store_failure(runner_id, msg, "local", "config", "blocked", 0)
        if (
            executor is not None
            and has_slot_policy
            and profile is not None
            and not profile.model_id
        ):
            if native_block := v1_driver.native_default_block_reason(
                stack, executor[0], runner_id.split(":", 1)[0], rule_chk, explicit=(":" in runner_id),
            ):
                return self._store_failure(runner_id, native_block, "local", "config", "blocked", 0)
        now = time.time()
        if executor is not None and not has_model_flag:
            native_target = v1_driver.effective_slot_model(stack, executor[0], runner_id.split(":", 1)[0], "")
            if native_target and not force:
                for native_key in v1_driver.model_backoff_keys(stack, executor[0], native_target):
                    native_cached = self.ledger.get_runner_health(native_key)
                    if native_cached is not None and native_cached.failure_domain != "config":
                        if v1_driver.is_health_in_active_backoff(native_cached, now=now):
                            return native_cached
        if ":" in runner_id and executor is not None and has_model_flag:
            explicit_mid = runner_id.split(":", 1)[1]
            for canon_key in v1_driver.model_backoff_keys(stack, executor[0], explicit_mid):
                if canon_key == runner_id:
                    continue
                canon_cached = self.ledger.get_runner_health(canon_key)
                if not force and canon_cached is not None and canon_cached.failure_domain != "config":
                    if v1_driver.is_health_in_active_backoff(canon_cached, now=now):
                        return canon_cached
        if (is_canary or has_pin) and executor is not None and profile is not None and has_model_flag:
            scoped_model = v1_driver.effective_slot_model(stack, executor[0], runner_id, profile.model_id)
            if scoped_model:
                for scoped_key in v1_driver.model_backoff_keys(stack, executor[0], scoped_model):
                    scoped_cached = self.ledger.get_runner_health(scoped_key)
                    if not force and scoped_cached is not None and scoped_cached.failure_domain != "config":
                        if v1_driver.is_health_in_active_backoff(scoped_cached, now=now):
                            return scoped_cached
        if not force and not (is_canary or has_pin) and ":" not in runner_id and executor is not None and has_model_flag:
            has_local_model_backoff = False
            try:
                prefix = f"{executor[0].lower()}:"
                has_local_model_backoff = any(
                    str(h.runner_id or "").strip().lower().startswith(prefix)
                    and h.failure_domain != "config"
                    and v1_driver.is_health_in_active_backoff(h, now=now)
                    for h in self.ledger.list_runner_health(host_id="local")
                )
            except Exception:
                has_local_model_backoff = True
            if has_local_model_backoff:
                if profile is None:
                    profile = self._configured_profile(runner_id, stack, executor)
                probe_model = v1_driver.effective_slot_model(
                    stack, executor[0], runner_id, profile.model_id if profile is not None else "",
                )
                if probe_model:
                    for scoped_key in v1_driver.model_backoff_keys(stack, executor[0], probe_model):
                        scoped_cached = self.ledger.get_runner_health(scoped_key)
                        if scoped_cached is not None and scoped_cached.failure_domain != "config":
                            if v1_driver.is_health_in_active_backoff(scoped_cached, now=now):
                                return scoped_cached
        cached = self.ledger.get_runner_health(runner_id)
        if not force and cached is not None and cached.failure_domain != "config":
            if cached.retry_after > now:
                return cached
        if not force:
            bucket_cooldown = self._active_bucket_quota_cooldown(
                runner_id, host_id="local", profile=profile, now=now,
            )
            if bucket_cooldown is not None and (
                cached is None
                or cached.status != "healthy"
                or float(cached.checked_at or 0.0) <= float(bucket_cooldown.checked_at or 0.0)
            ):
                return bucket_cooldown
        if not force and cached is not None and cached.failure_domain != "config":
            retry_blocked = cached.status == "blocked" and cached.retry_after > 0
            if not retry_blocked and now - cached.checked_at < self.health_ttl_secs:
                return cached

        if profile is None:
            profile = self._configured_profile(runner_id, stack, executor)
        if profile is None and executor is not None and executor[0] == "grok":
            return self._store_failure(
                runner_id,
                v1_driver.grok_mainline_lock_text(),
                "local", "config", "blocked", 0,
            )
        problem = ""
        if profile is None:
            problem = f"Unknown runner: {runner_id}"
        elif not (binary := shutil.which(profile.binary)):
            problem = f"Executable not found: {profile.binary}"
        else:
            try:
                problem = self._probe_cli(profile, binary, executor, force=force)
            except subprocess.TimeoutExpired as exc:
                return self.record_runtime_failure(
                    runner_id,
                    f"CLI probe timeout: {exc}",
                    binary=profile.binary,
                    model_id=profile.model_id,
                )
            except OSError as exc:
                problem = str(exc)

        if problem:
            domain, status = "cli_compat", "blocked"
            if problem.startswith("model_not_found:"):
                domain, status = "model_not_found", "degraded"
                problem = problem.split(":", 1)[1].strip()
            return self._store_failure(runner_id, problem, "local", domain, status, 0)

        reason = ""
        if executor is not None and executor[0] == "agy" and not profile.model_id:
            reason = "No explicit AGY model. Set HFLOW_AGY_MODEL or use agy:<model> if the CLI default is unavailable."
        health = RunnerHealth(runner_id, status="healthy", reason=reason, checked_at=time.time())
        self.ledger.upsert_runner_health(health)
        return health

    def _probe_cli(
        self,
        profile: RunnerProfile,
        binary: str,
        executor,
        *,
        force: bool = False,
    ) -> str:
        if profile.id == "mock":
            return ""
        cli, meta, _ = executor
        help_args = ("exec", "--help") if cli == "codex" else ("--help",)
        help_label = "exec --help" if cli == "codex" else "--help"
        probe_ttl = (
            min(model_stack.DEFAULT_CLI_PROBE_CACHE_TTL_SECS, float(self.health_ttl_secs))
            if self.health_ttl_secs > 0
            else 0.0
        )
        probe_home = self._stack()._hflow_home_override()
        probe_now = time.time()
        help_rc, help_out, help_err = model_stack.run_cached_cli_probe(
            binary,
            help_args,
            run_cmd=subprocess.run,
            timeout=10,
            ttl_secs=probe_ttl,
            force=force,
            home=probe_home,
            now=probe_now,
        )
        help_text = v1_driver.strip_ansi(help_out + help_err)
        if help_rc != 0:
            return f"{profile.binary} {help_label} exited {help_rc}: {help_text.strip()}"

        # Check the options emitted by the L3 builder, including its explicit-model path.
        advertised = set(_HELP_FLAGS.findall(help_text))
        supports_effort = "--reasoning-effort" in advertised
        required = {meta["model_flag"], *self._configured_options(
            profile, False, cli, meta, supports_effort=supports_effort,
        )}
        if profile.supports_readonly:
            required.update(self._configured_options(profile, True, cli, meta, supports_effort=supports_effort))
        required = {arg.split("=", 1)[0] for arg in required if arg and arg.startswith("-")}
        missing = required - advertised
        if missing:
            return f"{profile.binary} --help is missing {', '.join(sorted(missing))}"

        if cli == "cursor-agent" and profile.model_id:
            models_rc, models_out, models_err = model_stack.run_cached_cli_probe(
                binary,
                ("--list-models",),
                run_cmd=subprocess.run,
                timeout=15,
                ttl_secs=probe_ttl,
                force=force,
                home=probe_home,
                now=probe_now,
            )
            models_text = v1_driver.strip_ansi(models_out + models_err)
            if models_rc != 0:
                return f"{profile.binary} --list-models exited {models_rc}: {models_text.strip()}"
            unified = self._is_unified_cursor(profile.binary)
            discovered, default_m = model_stack.parse_cursor_models(models_text, unified=unified)
            listed = {m.model_id for m in discovered}
            if default_m:
                listed.add(default_m)
            for line in models_text.splitlines():
                stripped = line.strip()
                if stripped.lower().startswith("default model:"):
                    dm = stripped.split(":", 1)[1].strip()
                    if dm:
                        listed.add(dm)
                elif (row := _MODEL_ROW.match(line)) is not None:
                    listed.add(row.group(1))
            if profile.model_id not in listed:
                if self.auto_adapt and ":" not in profile.id and discovered:
                    try:
                        live_cat = model_stack.CatalogSnapshot(
                            clis={
                                "cursor-agent": model_stack.CliCatalogEntry(
                                    binary="cursor-agent",
                                    unified=unified,
                                    ok=True,
                                    default_model=default_m,
                                    models=discovered,
                                )
                            }
                        )
                        adapted = model_stack.ModelStack(catalog=live_cat).resolve_slot(
                            profile.id,
                            telemetry=self._model_telemetry(),
                            refresh=False,
                            unified_cursor=unified,
                        )
                        if adapted.model_id and adapted.model_id in listed:
                            return ""
                    except Exception:
                        pass
                return f"{profile.binary} --list-models does not contain {profile.model_id}"
        return self._catalog_model_gap(cli, profile)

    def _catalog_model_gap(self, cli: str, profile: RunnerProfile) -> str:
        """Warn when an explicit or pinned model is absent from a non-empty catalog.

        Unpinned slots (such as AGY with `HFLOW_AGY_MODEL`) are never rejected against
        a cached catalog. When a non-strict stale pin adaptively fell back to a healthy
        catalog model (explicit or native effective default), admit the slot.
        """
        if cli not in {"agy", "codex", "omp", "claude"}:
            return ""
        explicit = ":" in profile.id
        slot = profile.id.split(":", 1)[0]
        stack = self._stack()
        executor = stack.runner_executor(profile.id)
        if executor is not None and not str(executor[1].get("model_flag") or "").strip():
            return ""
        pin_id = "" if explicit else v1_driver.slot_pin_model(stack, slot)
        target = profile.model_id if explicit else pin_id
        if not target:
            return ""
        try:
            catalog = stack.catalog(refresh=False)
        except Exception:
            return ""
        entry = catalog.cli_entry(cli) if catalog is not None else None
        if entry is None or not entry.models:
            return ""
        if _catalog_lists_model(entry, target):
            return ""
        if not explicit:
            strict_pin = bool(stack._ms_config().get("strict_pin", False))
            if not strict_pin:
                if profile.model_id and _catalog_lists_model(entry, profile.model_id):
                    return ""
                if not profile.model_id:
                    eff_native = v1_driver.effective_slot_model(stack, cli, slot, "")
                    if eff_native and _catalog_lists_model(entry, eff_native):
                        return ""
        return f"model_not_found: {cli} catalog does not list {target}"

    def probe_all_runners(self, *, force: bool = False) -> dict[str, RunnerHealth]:
        return {runner_id: self.probe_runner_health(runner_id, force=force) for runner_id in self._runner_ids()}

    def record_runtime_failure(
        self,
        runner_id: str,
        error_text: str,
        *,
        host_id: str = "local",
        binary: str | None = None,
        model_id: str | None = None,
        policy: str | None = None,
        record_incident: bool = True,
    ) -> RunnerHealth:
        """Classify a runtime failure and persist its host-specific backoff."""
        runner_id = _runner_id(runner_id)
        reason = v1_driver.strip_ansi(error_text).strip()
        resolved_binary = str(binary).strip() if binary is not None else ""
        resolved_model = str(model_id).strip() if model_id is not None else ""
        if binary is None or model_id is None:
            profile = self._profile(runner_id)
            if profile is not None:
                if binary is None:
                    resolved_binary = profile.binary
                if model_id is None:
                    resolved_model = profile.model_id
        health_key = self._canary_scoped_health_key(runner_id, resolved_model, policy=policy) or runner_id
        health: RunnerHealth | None = None
        for domain, status, seconds, pattern in _FAILURE_RULES:
            if domain == "quota_exhausted":
                matched = detect_quota_exhausted(reason) is not None
            else:
                matched = re.search(pattern, reason, re.IGNORECASE) is not None
            if matched:
                health = self._store_failure(health_key, reason, host_id, domain, status, seconds)
                break
        if health is None:
            health = self._store_failure(health_key, reason, host_id, "", "degraded", 30)
        if record_incident:
            try:
                from . import selftest
                selftest.record_incident(
                    self.ledger,
                    text=reason,
                    runner_id=runner_id,
                    binary=resolved_binary,
                    model_id=resolved_model,
                    host_id=host_id,
                    source="runtime_failure",
                    failure_domain=health.failure_domain,
                )
            except Exception:
                pass
        return health

    def _probe_profile_health(self, profile: RunnerProfile) -> RunnerHealth:
        probe_fn = getattr(self, "probe_runner_health", None)
        if getattr(probe_fn, "__func__", None) is ResourceManager.probe_runner_health:
            return self._probe_runner_health(profile.id, force=False, profile=profile)
        return self.probe_runner_health(profile.id)

    def _remote_native_cli_backoff(
        self,
        cli: str,
        host_ids: Sequence[str],
        *,
        now: float | None = None,
    ) -> RunnerHealth | None:
        """Return any active ``cli:*`` model backoff on remote host(s) when ``--model`` is omitted.

        Because SSH launches for native slots omit ``--model`` and let the remote CLI
        select its own default model, the coordinator must not assume the remote host
        shares the coordinator's local default model.
        """
        prefix = f"{cli.lower()}:"
        check_now = time.time() if now is None else float(now)
        for hk in host_ids:
            if not hk or hk == "local":
                continue
            try:
                rows = self.ledger.list_runner_health(host_id=hk)
            except Exception:
                continue
            for health in rows:
                if (
                    str(health.runner_id or "").strip().lower().startswith(prefix)
                    and health.failure_domain != "config"
                    and v1_driver.is_health_in_active_backoff(health, now=check_now)
                ):
                    return health
        return None

    def usable_fleet_nodes(self, profile: RunnerProfile, fleet_nodes: list[FleetNode]) -> list[FleetNode]:
        if profile.id == "mock":
            return [node for node in fleet_nodes if node.online and node.is_local]
        usable: list[FleetNode] = []
        now = time.time()
        stack = self._stack()
        try:
            executor = stack.runner_executor(profile.id)
        except Exception:
            executor = None
        is_canary = self._is_canary_slot(profile.id, stack, executor)
        has_model_flag = bool(executor is not None and str(executor[1].get("model_flag") or "").strip())
        scoped_key = self._canary_scoped_health_key(profile.id, profile.model_id) if has_model_flag else None
        if not scoped_key and profile.model_id and executor is not None and has_model_flag:
            cand_key = f"{executor[0]}:{profile.model_id}"
            if cand_key != profile.id:
                scoped_key = cand_key
        host_health_cache: dict[str, list[RunnerHealth] | None] = {}
        bucket_cache: dict[str, str] = {}
        list_health_fn = getattr(self.ledger, "list_runner_health", None)

        def _rows_for_host(hkey: str) -> list[RunnerHealth] | None:
            if hkey in host_health_cache:
                return host_health_cache[hkey]
            if not callable(list_health_fn):
                host_health_cache[hkey] = None
                return None
            try:
                fetched = list(list_health_fn(host_id=hkey))
            except TypeError:
                try:
                    fetched = [h for h in list_health_fn() if getattr(h, "host_id", "local") == hkey]
                except Exception:
                    fetched = None
            except Exception:
                fetched = None
            host_health_cache[hkey] = fetched
            return fetched

        for node in fleet_nodes:
            if not node.online or profile.binary not in node.available_clis:
                continue
            if node.is_local:
                if self._probe_profile_health(profile).is_usable(now=now):
                    usable.append(node)
                continue
            host_keys = tuple(dict.fromkeys([k for k in (node.id, node.host_alias) if k]))
            node_ok = True
            for host_key in host_keys:
                health = self.ledger.get_runner_health(profile.id, host_key)
                if health is not None and not health.is_usable(now=now):
                    if not (health.retry_after > 0 and now >= health.retry_after):
                        node_ok = False
                        break
                bucket_cooldown = self._active_bucket_quota_cooldown(
                    profile.id,
                    host_id=host_key,
                    profile=profile,
                    now=now,
                    health_rows=_rows_for_host(host_key),
                    bucket_cache=bucket_cache,
                )
                if bucket_cooldown is not None and (
                    health is None
                    or health.status != "healthy"
                    or float(health.checked_at or 0.0) <= float(bucket_cooldown.checked_at or 0.0)
                ):
                    node_ok = False
                    break
            if not node_ok:
                continue
            if executor is not None:
                if is_canary:
                    node_profile = self._configured_profile(profile.id, stack, executor, host_ids=host_keys)
                    if node_profile is None:
                        continue
                    effective_remote_model = (node_profile.model_id or "").strip() if has_model_flag else ""
                else:
                    effective_remote_model = (profile.model_id or "").strip() if has_model_flag else ""
                if effective_remote_model:
                    check_keys = list(dict.fromkeys([
                        *v1_driver.model_backoff_keys(stack, executor[0], effective_remote_model),
                        *([scoped_key] if (not is_canary and scoped_key) else []),
                    ]))
                    for host_key in host_keys:
                        for ckey in check_keys:
                            health = self.ledger.get_runner_health(ckey, host_key)
                            if health is not None and not health.is_usable(now=now):
                                if not (health.retry_after > 0 and now >= health.retry_after):
                                    node_ok = False
                                    break
                        if not node_ok:
                            break
                    if not node_ok:
                        continue
                else:
                    cli_name_chk, meta_chk, rule_chk = executor
                    if cli_name_chk == "grok":
                        continue
                    if (
                        meta_chk.get("disabled_models")
                        or stack._global_exclude_patterns()
                        or stack.explicit_slot_exclude_patterns(rule_chk)
                        or (rule_chk is not None and model_stack._has_provider_policy(rule_chk))
                    ):
                        continue
                    if self._remote_native_cli_backoff(cli_name_chk, host_keys, now=now) is not None:
                        continue
            elif scoped_key:
                for host_key in host_keys:
                    health = self.ledger.get_runner_health(scoped_key, host_key)
                    if health is not None and not health.is_usable(now=now):
                        if not (health.retry_after > 0 and now >= health.retry_after):
                            node_ok = False
                            break
                if not node_ok:
                    continue
            usable.append(node)
        return usable

    def _fleet_usable(self, profile: RunnerProfile, fleet_nodes: list[FleetNode]) -> bool:
        return bool(self.usable_fleet_nodes(profile, fleet_nodes))

    def healthy_runners(
        self,
        candidates: list[str] | None = None,
        *,
        require_readonly: bool = False,
        exclude_families: set[str] | None = None,
        fleet_nodes: list[FleetNode] | None = None,
    ) -> list[RunnerProfile]:
        ids = self._runner_ids() if candidates is None else dict.fromkeys(map(_runner_id, candidates))
        excluded = exclude_families or set()

        def admit(runner_id: str) -> RunnerProfile | None:
            profile = self._profile(runner_id)
            if profile is None or profile.model_family in excluded:
                return None
            if require_readonly and not profile.supports_readonly:
                return None
            if fleet_nodes is None:
                usable = self._probe_profile_health(profile).is_usable()
            else:
                usable = self._fleet_usable(profile, fleet_nodes)
            return profile if usable else None

        if len(ids) <= 1:
            profiles = [admit(runner_id) for runner_id in ids]
        else:
            pool = ThreadPoolExecutor(max_workers=min(len(ids), 16))
            try:
                profiles = list(pool.map(admit, ids))
            except BaseException:
                pool.shutdown(wait=False, cancel_futures=True)
                raise
            else:
                pool.shutdown(wait=True)
        return [profile for profile in profiles if profile is not None]

    def select_failover_runner(
        self,
        failed_runner: str,
        candidates: list[str] | None = None,
        *,
        tried_runners: set[str] | tuple[str, ...] = (),
        tried_buckets: set[str] | tuple[str, ...] = (),
        failed_bucket: str | None = None,
        exclude_families: set[str] | tuple[str, ...] = (),
        require_readonly: bool = False,
        fleet_nodes: list[FleetNode] | None = None,
        allow_same_bucket_fallback: bool = True,
        require_known_family: bool = False,
    ) -> RunnerProfile | None:
        """Select the best healthy replacement runner after quota exhaustion."""
        ids = (
            [name for name in self._runner_ids() if name != "mock"]
            if candidates is None
            else list(candidates)
        )
        healthy = self.healthy_runners(
            ids,
            require_readonly=require_readonly,
            exclude_families=set(exclude_families) if exclude_families else None,
            fleet_nodes=fleet_nodes,
        )
        if not healthy:
            return None
        by_id = {p.id: p for p in healthy}
        failed_id = _runner_id(failed_runner)
        if failed_bucket is None and failed_id not in by_id and (failed := self._profile(failed_id)) is not None:
            by_id[failed_id] = failed
        ranked = rank_failover_candidates(
            failed_runner,
            [p.id for p in healthy],
            tried_runners=tried_runners,
            tried_buckets=tried_buckets,
            failed_bucket=failed_bucket,
            exclude_families=exclude_families,
            profiles=by_id,
            allow_same_bucket_fallback=allow_same_bucket_fallback,
            require_known_family=require_known_family,
        )
        if len(ranked) > 1:
            telemetry = self._model_telemetry(include_runners=True)
            if telemetry:
                stack = self._stack()
                ranked.sort(
                    key=lambda rid: 1 if runner_is_degraded(rid, telemetry, profiles=by_id, stack=stack) else 0
                )
        return by_id.get(ranked[0]) if ranked else None

    def select_heterogeneous_runner(
        self,
        primary_runner: str,
        *,
        candidates: list[str] | None = None,
        require_readonly: bool = False,
        strict_heterogeneous: bool = True,
    ) -> RunnerProfile | None:
        primary_id = _runner_id(primary_runner)
        primary = self._profile(primary_id)
        ids = candidates if candidates is not None else [name for name in self._runner_ids() if name != "mock"]
        healthy = self.healthy_runners(
            [name for name in ids if _runner_id(name) != primary_id], require_readonly=require_readonly,
        )
        telemetry = self._model_telemetry(include_runners=any(not profile.model_id for profile in healthy))
        eligible = [
            (idx, profile)
            for idx, profile in enumerate(healthy)
            if primary and "unknown" not in (primary.model_family, profile.model_family)
            and profile.model_family != primary.model_family
        ]
        if eligible:
            eligible.sort(key=lambda item: self._telemetry_rank_key(item[1], item[0], telemetry))
            return eligible[0][1]
        if healthy and not strict_heterogeneous:
            ranked = sorted(
                enumerate(healthy),
                key=lambda item: self._telemetry_rank_key(item[1], item[0], telemetry),
            )
            return ranked[0][1]
        return None

    def select_race_runners(
        self,
        requested: list[str],
        *,
        count: int = 3,
        allow_same_family: bool = False,
        min_reliability: float | None = None,
        exclude_low_tier: bool = False,
        explicit_runners: Iterable[str] | None = None,
        min_samples: int = DEFAULT_MIN_RELIABILITY_SAMPLES,
    ) -> list[RunnerProfile]:
        """Select healthy race runners, with optional tier and reliability admission."""
        if count < 2:
            return []
        ids = requested or [name for name in self._runner_ids() if name != "mock"]
        healthy = self.healthy_runners(ids)
        quality_gate = exclude_low_tier or min_reliability is not None
        telemetry = self._model_telemetry(
            include_runners=quality_gate or any(not profile.model_id for profile in healthy),
        )
        profiles = {profile.id: profile for profile in healthy}
        if quality_gate:
            admitted = filter_quality_runners(
                profiles,
                profiles=profiles,
                telemetry=telemetry,
                min_reliability=DEFAULT_MIN_QUALITY_RELIABILITY if min_reliability is None else min_reliability,
                min_samples=min_samples,
                allow_low_tier=not exclude_low_tier,
                explicit_runners=explicit_runners,
                min_count=2,
                min_families=0 if allow_same_family else 2,
                stack=self._stack(),
            )
            healthy = [profiles[rid] for rid in admitted]

        def race_rank(item: tuple[int, RunnerProfile]) -> tuple[int, int, float, int]:
            index, profile = item
            if quality_gate:
                tier = _tier_rank(_runner_tier(profile.id, profiles, self._stack()))
                degraded, neg_rel, idx = self._telemetry_rank_key(profile, index, telemetry, quality_gate=True)
                return (degraded, tier, neg_rel, idx)
            degraded, neg_rel, idx = self._telemetry_rank_key(profile, index, telemetry)
            return (degraded, 0, neg_rel, idx)

        unknown_families = _UNKNOWN_FAMILIES if quality_gate else {"unknown"}
        seen_families: set[str] = set()
        unique: list[RunnerProfile] = []
        fallback: list[RunnerProfile] = []
        for _, profile in sorted(enumerate(healthy), key=race_rank):
            family = profile.model_family.strip().lower() if quality_gate else profile.model_family
            if family in unknown_families or family in seen_families:
                fallback.append(profile)
            else:
                seen_families.add(family)
                unique.append(profile)
        selected = (unique + fallback if allow_same_family else unique)[:count]
        return selected if len(selected) >= 2 else []

    def _shared_compute_pool(self) -> ComputePool:
        """Reuse one pool so concurrent verifies share slots, affinity, and circuits."""
        pool = getattr(self, "_compute_pool", None)
        if pool is None:
            pool = ComputePool()
            self._compute_pool = pool
        return pool

    def _remember_verify_cache(
        self,
        result: VerifyResult,
        *,
        tree_sha: str,
        cmd_hash: str,
        env_key: str,
        cwd_key: str,
        cfg: Mapping[str, Any],
        work_dir: str,
        use_cache: bool,
    ) -> None:
        if not (use_cache and cfg.get("verify_cache_enabled") and tree_sha and result.passed):
            return
        put = getattr(self.ledger, "put_verify_cache", None)
        if not callable(put):
            return
        put(
            tree_sha=tree_sha,
            cmd_hash=cmd_hash,
            env_key=env_key,
            cwd_key=cwd_key,
            result=result,
            ttl_secs=int(cfg.get("verify_cache_ttl_secs") or 86400),
            repo_path=work_dir,
        )

    @staticmethod
    def _sre_token_env(pool: Any = None) -> str | None:
        reporter = getattr(pool, "_sre_reporter", None)
        current_config = getattr(reporter, "current_config", None)
        if not callable(current_config):
            return None
        try:
            config = current_config()
        except Exception:
            return None
        return config.get("token_env") if isinstance(config, Mapping) else None

    def _local_sre_token_env(self, pool: Any = None) -> dict[str, str]:
        token_env = self._sre_token_env(pool)
        return strip_sre_token_env(os.environ, extra_token_envs=(token_env,) if token_env else ())

    def _execute_local_verification(
        self,
        result: VerifyResult,
        command: str,
        work_dir: str,
        timeout_secs: int,
        log_dir: Path | None,
        stop_event: threading.Event | None = None,
        on_proc: Callable[[subprocess.Popen], None] | None = None,
        token_env_pool: Any = None,
    ) -> VerifyResult:
        """Run the historical local `/bin/sh -c` verifier."""
        result.host = "local"
        started = time.monotonic()
        try:
            if stop_event is None and on_proc is None:
                proc = subprocess.run(
                    ["/bin/sh", "-c", command], cwd=work_dir, timeout=timeout_secs,
                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    env=self._local_sre_token_env(token_env_pool),
                )
                result.exit_code = proc.returncode
                result.status = "pass" if proc.returncode == 0 else "fail"
                output = _process_output(proc)
            else:
                output = _run_abortable_shell(
                    result, command, work_dir, timeout_secs, stop_event, on_proc, token_env_pool,
                )
        except subprocess.TimeoutExpired as exc:
            result.status = "timeout"
            output = _process_output(exc) or _output_bytes(str(exc))
        except Exception as exc:
            result.status = "error"
            output = _output_bytes(f"{type(exc).__name__}: {exc}")
        result.duration_ms = int((time.monotonic() - started) * 1000)
        observed = result.status
        if log_dir is not None:
            try:
                result.log_ref = _write_verify_log(log_dir, output)
            except OSError as exc:
                result.status = "error"
                output += _output_bytes(f"\nCould not save verification log: {exc}")
        text = output.decode("utf-8", errors="replace")
        result.output_tail = text[-4000:]
        if observed == "timeout":
            result.failure_domain = "timeout"
            result.failed_targets = extract_failed_targets(text)
        elif observed == "fail":
            result.failure_domain = "verify_fail"
            result.failed_targets = extract_failed_targets(text)
        return result

    def _offload_verification(
        self,
        pool: Any,
        command: str,
        work_dir: str,
        *,
        subject_sha: str,
        check_id: str,
        timeout_secs: int,
        log_dir: Path | None,
        preferred_host: str,
        required_capabilities: Sequence[str],
        shard_on: bool,
        allow_fallback_local: bool = True,
        max_shards: int | None = None,
        force_shard: bool = False,
        stop_event: threading.Event | None = None,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
    ) -> VerifyResult | None:
        """Dispatch to the pool. None means the caller should run the local shell."""
        if stop_event is not None and stop_event.is_set():
            return VerifyResult(
                check_id=check_id, command=command, subject_sha=subject_sha,
                status="error", host=preferred_host or "remote", failure_domain="aborted",
            )
        kwargs = dict(
            subject_sha=subject_sha,
            preferred_host=preferred_host,
            required_capabilities=required_capabilities,
            timeout_secs=timeout_secs,
            fallback_local=False,
            check_id=check_id,
        )

        def accepts_kwarg(method, name: str) -> bool:
            try:
                parameters = inspect.signature(method).parameters.values()
                return any(p.name == name or p.kind is inspect.Parameter.VAR_KEYWORD
                           for p in parameters)
            except (TypeError, ValueError):
                return False

        try:
            if shard_on and _remote_free_slots(pool) >= 2:
                shard_kwargs = dict(kwargs)
                if max_shards is not None:
                    shard_kwargs["max_shards"] = max_shards
                method = pool.run_sharded_verification
                if force_shard and accepts_kwarg(method, "force_shard"):
                    shard_kwargs["force_shard"] = True
                if accepts_kwarg(method, "stop_event"):
                    shard_kwargs["stop_event"] = stop_event
                if accepts_kwarg(method, "clean_untracked"):
                    shard_kwargs["clean_untracked"] = clean_untracked
                if accepts_kwarg(method, "preserve_build_outputs"):
                    shard_kwargs["preserve_build_outputs"] = preserve_build_outputs
                run = method(command, work_dir, **shard_kwargs)
            else:
                method = pool.run_command
                if accepts_kwarg(method, "stop_event"):
                    kwargs["stop_event"] = stop_event
                if accepts_kwarg(method, "clean_untracked"):
                    kwargs["clean_untracked"] = clean_untracked
                if accepts_kwarg(method, "preserve_build_outputs"):
                    kwargs["preserve_build_outputs"] = preserve_build_outputs
                run = method(command, work_dir, **kwargs)
        except (OSError, subprocess.SubprocessError) as exc:
            if stop_event is not None and stop_event.is_set():
                return VerifyResult(
                    check_id=check_id, command=command, subject_sha=subject_sha,
                    status="error", host=preferred_host or "remote", failure_domain="aborted",
                )
            if allow_fallback_local:
                return None
            return VerifyResult(
                check_id=check_id,
                command=command,
                subject_sha=subject_sha,
                status="error",
                output_tail=f"{type(exc).__name__}: {exc}"[-4000:],
                host=preferred_host or "remote",
                failure_domain="remote_env_error",
            )
        if stop_event is not None and stop_event.is_set():
            return VerifyResult(
                check_id=check_id, command=command, subject_sha=subject_sha,
                status="error", host=getattr(run, "host", preferred_host or "remote"),
                failure_domain="aborted",
            )
        shard_rows = getattr(run, "shard_results", None) or []
        shard_infra = any(
            isinstance(row, dict) and row.get("failure_domain") == "remote_env_error" for row in shard_rows
        )
        if getattr(run, "failure_domain", "") == "aborted" or any(
            isinstance(row, dict) and row.get("failure_domain") == "aborted" for row in shard_rows
        ):
            return VerifyResult(
                check_id=check_id, command=command, subject_sha=subject_sha,
                status="error", host=getattr(run, "host", preferred_host or "remote"),
                failure_domain="aborted",
            )
        if getattr(run, "failure_domain", "") == "remote_env_error" or shard_infra:
            if allow_fallback_local:
                return None
            if shard_infra and getattr(run, "failure_domain", "") != "remote_env_error":
                run.failure_domain = "remote_env_error"
                run.status = "error"
                run.ok = False
        result = pool.to_verify_result(
            run, check_id=check_id, command=command, subject_sha=subject_sha,
        )
        if log_dir is not None:
            payload = getattr(run, "output", "") or getattr(run, "output_tail", "") or result.output_tail
            try:
                result.log_ref = _write_verify_log(log_dir, _output_bytes(payload))
            except OSError as exc:
                result.status = "error"
                result.output_tail = (result.output_tail + f"\nCould not save verification log: {exc}")[-4000:]
        return result

    def run_verification(
        self,
        command: str,
        work_dir: str,
        *,
        subject_sha: str,
        run_id: str = "",
        task_id: str = "",
        attempt_id: str = "",
        check_id: str = "default",
        timeout_secs: int = 600,
        log_dir: Path | None = None,
        verify_host: str = "",
        use_cache: bool = True,
        shard: bool | None = None,
        max_shards: int | None = None,
        required_capabilities: Sequence[str] = (),
        compute_pool: Any = None,
        stop_event: threading.Event | None = None,
        on_proc: Callable[[subprocess.Popen], None] | None = None,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
        prefer_host: str = "",
        force_local: bool = False,
    ) -> VerifyResult:
        """Execute verification locally or on the compute pool and record the result."""
        fingerprint = (
            f"Python {platform.python_version()} / "
            f"{platform.system()} {platform.release()} {platform.machine()}"
        )
        result = VerifyResult(
            check_id, command, subject_sha, status="not_run", env_fingerprint=fingerprint,
        )
        if not command.strip():
            if run_id:
                self.ledger.save_verify_result(run_id, task_id, attempt_id, result)
            return result

        cfg = compute_pool_config()
        pool_on = bool(cfg.get("enabled")) and str(cfg.get("mode") or "") != "off"
        caller_host = str(verify_host or "").strip()
        # A disabled pool must ignore a leftover nonlocal verify_host.
        configured_host = str(cfg.get("verify_host") or "").strip() if pool_on else ""
        resolved_host = caller_host or configured_host
        if force_local or resolved_host.lower() == "local":
            offload = False
        elif resolved_host:
            # Explicit --host, including auto, is a caller request. auto is not a
            # leftover verify_host from a disabled pool.
            offload = True
        else:
            offload = pool_on
        if stop_event is not None and stop_event.is_set():
            result.host = (resolved_host or "remote") if offload else "local"
            result.status = "error"
            result.output_tail = "verification aborted"
            result.failure_domain = "aborted"
            if log_dir is not None:
                try:
                    result.log_ref = _write_verify_log(log_dir, _output_bytes(result.output_tail))
                except OSError as exc:
                    result.output_tail = (result.output_tail + f"\nCould not save verification log: {exc}")[-4000:]
            if run_id:
                self.ledger.save_verify_result(run_id, task_id, attempt_id, result)
            return result
        cache_ok = bool(use_cache and cfg.get("verify_cache_enabled"))
        ledger_get = getattr(self.ledger, "get_verify_cache", None)
        ledger_put = getattr(self.ledger, "put_verify_cache", None)
        cache_capable = cache_ok and (callable(ledger_get) or callable(ledger_put))
        # Skip git unless cache or offload needs a tree SHA. Local callers patch
        # subprocess.run and time.monotonic with exact call counts.
        resolved_git: dict[str, str] = {}
        if offload:
            tree_sha = _clean_git_tree_sha(work_dir, subject_sha, _resolved=resolved_git)
        elif cache_capable:
            tree_sha = _clean_git_tree_sha(work_dir)
        else:
            tree_sha = ""
        resolved_commit = resolved_git.get("commit", "")
        head_commit = resolved_git.get("head", "")
        effective_subject = resolved_commit or subject_sha
        # Dirty HEAD and non-git trees have no clean SHA. A remote checkout of HEAD would
        # ignore those edits and can report a false pass, even for an explicit host.
        if offload and not tree_sha:
            offload = False
        cmd_hash = ""
        env_key = ""
        local_env_key = ""
        cwd_key = ""
        preferred = "auto" if resolved_host.lower() in ("", "auto") else resolved_host
        pool = (compute_pool if compute_pool is not None else self._shared_compute_pool()) if offload else None
        eligible_hosts = (
            _pool_eligible_remote_hosts(pool, cfg)
            if (offload and preferred.lower() == "auto")
            else None
        )
        prefer_candidate = str(prefer_host or "").strip()
        if (
            offload
            and preferred.lower() == "auto"
            and prefer_candidate
            and prefer_candidate.lower() not in ("auto", "local")
            and (eligible_hosts is None or prefer_candidate.lower() in eligible_hosts)
        ):
            preferred = prefer_candidate
        if cache_capable:
            cmd_hash = hashlib.sha256(command.strip().encode("utf-8")).hexdigest()
            local_env_key = _verify_cache_env_key(fingerprint)
            if offload:
                env_key = _verify_cache_env_key(
                    fingerprint, remote_host=preferred, required_capabilities=required_capabilities,
                    pool_cfg=cfg, fleet_hosts=eligible_hosts,
                )
            else:
                env_key = local_env_key
            cwd_key = _verify_cache_cwd_key(work_dir)
            if tree_sha and callable(ledger_get):
                cached = ledger_get(
                    tree_sha=tree_sha, cmd_hash=cmd_hash, env_key=env_key, cwd_key=cwd_key,
                )
                if _verify_cache_hit_valid(
                    cached, offload=offload, preferred_host=preferred, eligible_hosts=eligible_hosts,
                ):
                    cached.cached = True
                    cached.subject_sha = subject_sha
                    if run_id:
                        self.ledger.save_verify_result(run_id, task_id, attempt_id, cached)
                    return cached

        store_tree_sha = tree_sha
        if offload:
            assert pool is not None
            shard_on = bool(cfg.get("shard_verify", True)) if shard is None else bool(shard)
            force_shard = shard is True
            # Never fall back to controller worktree (HEAD) when verifying a distinct historical commit.
            is_historical = bool(resolved_commit and head_commit and resolved_commit != head_commit)
            allow_local_fallback = bool(cfg.get("fallback_local", True)) and not is_historical
            remote = self._offload_verification(
                pool, command, work_dir,
                subject_sha=effective_subject, check_id=check_id, timeout_secs=timeout_secs,
                log_dir=log_dir, preferred_host=preferred,
                required_capabilities=required_capabilities, shard_on=shard_on,
                allow_fallback_local=allow_local_fallback,
                max_shards=max_shards,
                force_shard=force_shard,
                stop_event=stop_event,
                clean_untracked=clean_untracked,
                preserve_build_outputs=preserve_build_outputs,
            )
            if remote is not None:
                remote.subject_sha = subject_sha
                result = remote
            else:
                # Re-check current controller worktree tree SHA right before local fallback so a
                # concurrent HEAD move during remote execution cannot poison the old tree's cache.
                fallback_tree_before = _clean_git_tree_sha(work_dir) if cache_capable else ""
                result = self._execute_local_verification(
                    result, command, work_dir, timeout_secs, log_dir,
                    stop_event=stop_event, on_proc=on_proc,
                    token_env_pool=pool,
                )
                fallback_tree_after = _clean_git_tree_sha(work_dir) if (cache_capable and fallback_tree_before) else ""
                store_tree_sha = fallback_tree_before if (fallback_tree_before and fallback_tree_before == fallback_tree_after) else ""
        else:
            result = self._execute_local_verification(
                result, command, work_dir, timeout_secs, log_dir,
                stop_event=stop_event, on_proc=on_proc,
                token_env_pool=compute_pool,
            )
        store_env_key = (
            _verify_cache_store_env_key(
                result.host,
                local_env_key=local_env_key,
                requested_host=preferred if offload else "local",
                fingerprint=fingerprint,
                required_capabilities=required_capabilities,
                pool_cfg=cfg,
                fleet_hosts=eligible_hosts,
            )
            if cache_capable
            else ""
        )
        if store_env_key and store_tree_sha:
            self._remember_verify_cache(
                result, tree_sha=store_tree_sha, cmd_hash=cmd_hash, env_key=store_env_key, cwd_key=cwd_key,
                cfg=cfg, work_dir=work_dir, use_cache=use_cache,
            )
        if run_id:
            self.ledger.save_verify_result(run_id, task_id, attempt_id, result)
        return result

    def run_verification_sequence(
        self,
        commands: Sequence[str],
        work_dir: str,
        *,
        subject_sha: str,
        run_id: str = "",
        task_id: str = "",
        attempt_id: str = "",
        check_ids: Sequence[str] = (),
        timeout_secs: int = 600,
        log_dir: Path | None = None,
        verify_host: str = "",
        use_cache: bool = False,
        required_capabilities: Sequence[str] = (),
        compute_pool: Any = None,
        stop_event: threading.Event | None = None,
        on_proc: Callable[[subprocess.Popen], None] | None = None,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
        force_local: bool = False,
    ) -> list[VerifyResult]:
        """Run a multi-step verification sequence in one held slot with per-step caching disabled."""
        cmd_pairs: list[tuple[str, str]] = []
        for idx, raw_cmd in enumerate(commands, 1):
            cmd = str(raw_cmd or "")
            cid = (
                str(check_ids[idx - 1])
                if idx - 1 < len(check_ids) and str(check_ids[idx - 1]).strip()
                else (f"shard-{idx}" if len(commands) > 1 else "default")
            )
            cmd_pairs.append((cid, cmd))
        if not cmd_pairs:
            return []
        if len(cmd_pairs) == 1:
            cid, cmd = cmd_pairs[0]
            return [self.run_verification(
                cmd, work_dir,
                subject_sha=subject_sha,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                check_id=cid,
                timeout_secs=timeout_secs,
                log_dir=log_dir,
                verify_host=verify_host,
                use_cache=use_cache,
                required_capabilities=required_capabilities,
                compute_pool=compute_pool,
                stop_event=stop_event,
                on_proc=on_proc,
                clean_untracked=clean_untracked,
                preserve_build_outputs=preserve_build_outputs,
                force_local=force_local,
            )]

        fingerprint = (
            f"Python {platform.python_version()} / "
            f"{platform.system()} {platform.release()} {platform.machine()}"
        )
        non_blank = [(cid, cmd) for cid, cmd in cmd_pairs if cmd.strip()]
        if not non_blank:
            blank = VerifyResult(
                cmd_pairs[0][0], cmd_pairs[0][1], subject_sha,
                status="not_run", env_fingerprint=fingerprint,
            )
            if run_id:
                self.ledger.save_verify_result(run_id, task_id, attempt_id, blank)
            return [blank]

        cfg = compute_pool_config()
        pool_on = bool(cfg.get("enabled")) and str(cfg.get("mode") or "") != "off"
        caller_host = str(verify_host or "").strip()
        configured_host = str(cfg.get("verify_host") or "").strip() if pool_on else ""
        resolved_host = caller_host or configured_host
        if force_local or resolved_host.lower() == "local":
            offload = False
        elif resolved_host:
            offload = True
        else:
            offload = pool_on

        if stop_event is not None and stop_event.is_set():
            aborted = VerifyResult(
                non_blank[0][0], non_blank[0][1], subject_sha,
                status="error", output_tail="verification aborted",
                env_fingerprint=fingerprint,
                host=(resolved_host or "remote") if offload else "local",
                failure_domain="aborted",
            )
            if log_dir is not None:
                try:
                    aborted.log_ref = _write_verify_log(log_dir, _output_bytes(aborted.output_tail))
                except OSError as exc:
                    aborted.output_tail = (aborted.output_tail + f"\nCould not save verification log: {exc}")[-4000:]
            if run_id:
                self.ledger.save_verify_result(run_id, task_id, attempt_id, aborted)
            return [aborted]

        resolved_git: dict[str, str] = {}
        tree_sha = _clean_git_tree_sha(work_dir, subject_sha, _resolved=resolved_git) if offload else ""
        resolved_commit = resolved_git.get("commit", "")
        head_commit = resolved_git.get("head", "")
        effective_subject = resolved_commit or subject_sha
        if offload and not tree_sha:
            offload = False
        preferred = "auto" if resolved_host.lower() in ("", "auto") else resolved_host
        pool = (compute_pool if compute_pool is not None else self._shared_compute_pool()) if offload else None

        def _run_local_all(token_env_pool: Any) -> list[VerifyResult]:
            local_results: list[VerifyResult] = []
            for cid, cmd in non_blank:
                step = VerifyResult(cid, cmd, subject_sha, status="not_run", env_fingerprint=fingerprint)
                if stop_event is not None and stop_event.is_set():
                    step.host = "local"
                    step.status = "error"
                    step.output_tail = "verification aborted"
                    step.failure_domain = "aborted"
                    if log_dir is not None:
                        try:
                            step.log_ref = _write_verify_log(log_dir, _output_bytes(step.output_tail))
                        except OSError as exc:
                            step.output_tail = (step.output_tail + f"\nCould not save verification log: {exc}")[-4000:]
                else:
                    step = self._execute_local_verification(
                        step, cmd, work_dir, timeout_secs, log_dir,
                        stop_event=stop_event, on_proc=on_proc,
                        token_env_pool=token_env_pool,
                    )
                if run_id:
                    self.ledger.save_verify_result(run_id, task_id, attempt_id, step)
                local_results.append(step)
                if not step.passed:
                    break
            return local_results

        if not offload:
            return _run_local_all(compute_pool)

        assert pool is not None
        is_historical = bool(resolved_commit and head_commit and resolved_commit != head_commit)
        allow_local_fallback = bool(cfg.get("fallback_local", True)) and not is_historical
        seq_method = getattr(pool, "run_command_sequence", None)

        if callable(seq_method):
            def accepts_kwarg(method, name: str) -> bool:
                try:
                    parameters = inspect.signature(method).parameters.values()
                    return any(p.name == name or p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters)
                except (TypeError, ValueError):
                    return False

            seq_kwargs: dict[str, Any] = dict(
                subject_sha=effective_subject,
                preferred_host=preferred,
                required_capabilities=required_capabilities,
                timeout_secs=timeout_secs,
                fallback_local=False,
                check_ids=[cid for cid, _ in non_blank],
            )
            if accepts_kwarg(seq_method, "stop_event"):
                seq_kwargs["stop_event"] = stop_event
            if accepts_kwarg(seq_method, "clean_untracked"):
                seq_kwargs["clean_untracked"] = clean_untracked
            if accepts_kwarg(seq_method, "preserve_build_outputs"):
                seq_kwargs["preserve_build_outputs"] = preserve_build_outputs
            try:
                runs = list(seq_method([cmd for _, cmd in non_blank], work_dir, **seq_kwargs))
            except (OSError, subprocess.SubprocessError) as exc:
                if stop_event is not None and stop_event.is_set():
                    aborted = VerifyResult(
                        non_blank[0][0], non_blank[0][1], subject_sha,
                        status="error", output_tail="verification aborted",
                        env_fingerprint=fingerprint, host=preferred or "remote",
                        failure_domain="aborted",
                    )
                    if run_id:
                        self.ledger.save_verify_result(run_id, task_id, attempt_id, aborted)
                    return [aborted]
                if allow_local_fallback:
                    return _run_local_all(pool)
                err_res = VerifyResult(
                    non_blank[0][0], non_blank[0][1], subject_sha,
                    status="error",
                    output_tail=f"{type(exc).__name__}: {exc}"[-4000:],
                    env_fingerprint=fingerprint,
                    host=preferred or "remote",
                    failure_domain="remote_env_error",
                )
                if run_id:
                    self.ledger.save_verify_result(run_id, task_id, attempt_id, err_res)
                return [err_res]

            if stop_event is not None and stop_event.is_set() or any(
                getattr(run, "failure_domain", "") == "aborted" for run in runs
            ):
                aborted_host = getattr(runs[-1], "host", preferred or "remote") if runs else (preferred or "remote")
                aborted_cid, aborted_cmd = non_blank[min(len(runs) - 1, len(non_blank) - 1)] if runs else non_blank[0]
                aborted = VerifyResult(
                    aborted_cid, aborted_cmd, subject_sha,
                    status="error", output_tail="verification aborted",
                    env_fingerprint=fingerprint, host=aborted_host,
                    failure_domain="aborted",
                )
                if run_id:
                    self.ledger.save_verify_result(run_id, task_id, attempt_id, aborted)
                return [aborted]

            if not runs or any(getattr(run, "failure_domain", "") == "remote_env_error" for run in runs):
                if allow_local_fallback:
                    return _run_local_all(pool)
                if not runs:
                    err_res = VerifyResult(
                        non_blank[0][0], non_blank[0][1], subject_sha,
                        status="error", output_tail="no eligible remote compute slot",
                        env_fingerprint=fingerprint, host=preferred or "remote",
                        failure_domain="remote_env_error",
                    )
                    if run_id:
                        self.ledger.save_verify_result(run_id, task_id, attempt_id, err_res)
                    return [err_res]

            results: list[VerifyResult] = []
            for (cid, cmd), run in zip(non_blank, runs):
                step = pool.to_verify_result(run, check_id=cid, command=cmd, subject_sha=subject_sha)
                if log_dir is not None:
                    payload = getattr(run, "output", "") or getattr(run, "output_tail", "") or step.output_tail
                    try:
                        step.log_ref = _write_verify_log(log_dir, _output_bytes(payload))
                    except OSError as exc:
                        step.status = "error"
                        step.output_tail = (step.output_tail + f"\nCould not save verification log: {exc}")[-4000:]
                if run_id:
                    self.ledger.save_verify_result(run_id, task_id, attempt_id, step)
                results.append(step)
                if not step.passed:
                    break
            return results

        # Narrow custom pool mock without run_command_sequence: execute sequentially
        # with per-step caching disabled, keeping build outputs and pinning to the first host/local.
        fallback_results: list[VerifyResult] = []
        first_host = ""
        ran_local = False
        for idx, (cid, cmd) in enumerate(non_blank, 1):
            step = self.run_verification(
                cmd, work_dir,
                subject_sha=subject_sha,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                check_id=cid,
                timeout_secs=timeout_secs,
                log_dir=log_dir,
                verify_host=verify_host,
                use_cache=False,
                shard=False,
                required_capabilities=required_capabilities,
                compute_pool=pool,
                stop_event=stop_event,
                on_proc=on_proc,
                clean_untracked=clean_untracked if idx == 1 else False,
                preserve_build_outputs=preserve_build_outputs if idx == 1 else True,
                prefer_host=(first_host if idx > 1 and first_host and first_host.lower() != "local" else ""),
                force_local=force_local or ran_local,
            )
            if idx == 1:
                first_host = str(step.host or "").split(",")[0].strip()
                ran_local = first_host.lower() == "local"
            fallback_results.append(step)
            if not step.passed:
                break
        return fallback_results

    @staticmethod
    def _headless_options(
        profile: RunnerProfile, readonly: bool, *, cli: str | None = None,
        unified_cursor: bool | None = None,
    ) -> list[str]:
        binary = cli or profile.binary
        if binary == "codex":
            return ["--sandbox", "read-only" if readonly else "workspace-write", "--json"]
        if binary == "claude":
            permissions = (
                ["--permission-mode", "plan", "--tools", "Read,Grep,Glob", "--strict-mcp-config"]
                if readonly else ["--dangerously-skip-permissions"]
            )
            return ["--print", *permissions]
        if binary == "agy":
            if readonly:
                return ["--print", "--mode", "plan", "--sandbox"]
            return ["--print", "--dangerously-skip-permissions"]
        if binary == "omp":
            return ["--print", "--auto-approve", "--approval-mode=yolo"]
        if binary == "grok":
            return ["--single", "--always-approve", "--permission-mode", "bypassPermissions",
                    "--sandbox", "disabled", "--no-plan", "--reasoning-effort", model_stack.GROK_CLI_DEFAULT_EFFORT]
        if binary == "cursor-agent" and (
            unified_cursor if unified_cursor is not None else not profile.supports_readonly
        ):
            return ["--single", "--always-approve", "--permission-mode", "bypassPermissions",
                    "--sandbox", "disabled", "--no-plan"]
        if readonly:
            return ["--print", "--trust", "--mode", "ask"]
        return ["--print", "--force", "--sandbox", "disabled", "--trust", "--approve-mcps"]

    def _user_set_headless_args(self, cli: str) -> list[str] | None:
        try:
            cfg = self._stack()._config()
        except Exception:
            return None
        executors = cfg.get("executors") if isinstance(cfg, dict) else None
        if not isinstance(executors, dict):
            return None
        for key, value in executors.items():
            if model_stack._normalize_cli_name(str(key)) != cli or not isinstance(value, dict):
                continue
            supplied = value.get("headless_args")
            if "headless_args" in value and isinstance(supplied, list):
                return list(supplied)
        return None

    def _configured_options(
        self, profile: RunnerProfile, readonly: bool, cli: str, meta: dict, *, supports_effort: bool | None = None,
    ) -> list[str]:
        unified_cursor = cli == "cursor-agent" and self._is_unified_cursor(profile.binary)
        try:
            config = self._stack()._config()
        except Exception:
            config = None
        options = meta["headless_args"]
        allow_effort = False
        if self._user_set_headless_args(cli) is None:
            override = v1_driver.manifest_headless_override(cli, readonly=readonly, config=config)
            if override is not None:
                options = override
                allow_effort = True
        if options is None:
            options = self._headless_options(profile, readonly, cli=cli, unified_cursor=unified_cursor)
            allow_effort = True
            if cli == "grok" and any(
                a in ("--reasoning-effort", "--effort") or str(a).startswith(("--reasoning-effort=", "--effort="))
                for a in meta["extra_args"]
            ):
                options = [
                    a for i, a in enumerate(options)
                    if a != "--reasoning-effort" and not (i and options[i - 1] == "--reasoning-effort")
                ]
        options = [*options, *meta["extra_args"]]
        if unified_cursor:
            effective_supports_effort = (
                supports_effort
                if supports_effort is not None
                else self._cursor_supports_effort_override
            )
            options.extend(v1_driver.cursor_agent_reasoning_effort_args(
                profile.binary, profile.model_id, options, supported=effective_supports_effort,
            ))
        if allow_effort:
            options.extend(v1_driver.manifest_effort_args(
                cli,
                profile.model_id,
                options,
                custom_models=meta.get("custom_models"),
                config=config,
            ))
        if extra_block := model_stack.extra_args_model_override_reason(
            cli, options, model_flag=str(meta.get("model_flag") or ""),
        ):
            raise ValueError(extra_block)
        return options

    def build_headless_cmd(
        self,
        runner: str,
        prompt: str,
        *,
        readonly: bool = False,
        telemetry_out: dict[str, Any] | None = None,
        host_id: str = "local",
        host_ids: tuple[str, ...] | list[str] | None = None,
        attempt_id: str | None = None,
    ) -> list[str]:
        """Build a real non-interactive invocation for the selected runner and model."""
        runner_id = _runner_id(runner)
        stack = self._stack()
        executor = stack.runner_executor(runner_id)
        if executor is not None and not executor[1]["enabled"]:
            raise ValueError(f"Executor {executor[0]} disabled in config")
        if executor is not None:
            if extra_block := model_stack.executor_args_model_override_reason(
                executor[0],
                executor[1],
                config=stack._config(),
                hflow_home=stack._hflow_home_override(),
            ):
                raise ValueError(extra_block)
        if ":" in runner_id and executor is not None:
            disabled_reason = v1_driver.runner_model_block_reason(
                stack, executor[0], runner_id.split(":", 1)[1],
            )
            if disabled_reason:
                raise ValueError(disabled_reason)
        check_hosts = tuple(dict.fromkeys(h for h in (host_ids or (host_id,)) if h)) or ("local",)
        resolved_holder: list[model_stack.ResolvedSlot] = []
        profile = self._configured_profile(
            runner_id,
            stack,
            executor,
            host_ids=check_hosts,
            attempt_id=attempt_id,
            resolved_out=resolved_holder,
        )
        if profile is None:
            if _provider_governed_slot(runner_id, executor):
                raise ValueError(f"No OMP model meets the provider policy for '{runner_id}'")
            if executor is not None and ":" not in runner_id and v1_driver._omp_slot_requires_model(
                executor[0], executor[2], model_stack.canonical_slot(runner_id),
            ):
                raise ValueError(f"No model available for OMP slot '{runner_id}'")
            raise ValueError(f"Unknown runner: {runner}")
        if readonly and not profile.supports_readonly:
            raise ValueError(f"Runner does not support read-only execution: {runner}")
        local_hosts = tuple(h for h in check_hosts if h == "local")
        remote_hosts = tuple(h for h in check_hosts if h != "local")
        explicit_profile_model = (profile.model_id or "").strip()
        has_model_flag = bool(executor is not None and executor[1].get("model_flag"))
        effective_argv_model = explicit_profile_model if has_model_flag else ""
        local_effective_model = (
            v1_driver.effective_slot_model(
                stack, executor[0], runner_id.split(":", 1)[0] if not has_model_flag else runner_id, effective_argv_model,
            )
            if (profile.id != "mock" and executor is not None and (effective_argv_model or local_hosts))
            else effective_argv_model
        )
        if profile.id != "mock" and executor is not None:
            cli_name_chk, meta_chk, rule_chk = executor
            if effective_argv_model:
                if disabled_explicit := v1_driver.runner_model_block_reason(stack, cli_name_chk, effective_argv_model):
                    raise ValueError(disabled_explicit)
                for hk in check_hosts:
                    for mkey in v1_driver.model_backoff_keys(stack, cli_name_chk, effective_argv_model):
                        try:
                            model_health = self.ledger.get_runner_health(mkey, host_id=hk)
                        except Exception:
                            model_health = None
                        if v1_driver.is_health_in_active_backoff(model_health):
                            raise ValueError(f"Model '{mkey}' is currently in backoff")
            else:
                if explicit_profile_model:
                    if disabled_explicit := v1_driver.runner_model_block_reason(stack, cli_name_chk, explicit_profile_model):
                        raise ValueError(disabled_explicit)
                if local_hosts:
                    if native_block := v1_driver.native_default_block_reason(
                        stack,
                        cli_name_chk,
                        runner_id.split(":", 1)[0] if not has_model_flag else runner_id,
                        rule_chk,
                        explicit=(":" in runner_id),
                    ):
                        raise ValueError(native_block)
                if local_hosts and local_effective_model:
                    for mkey in v1_driver.model_backoff_keys(stack, cli_name_chk, local_effective_model):
                        try:
                            model_health = self.ledger.get_runner_health(mkey, host_id="local")
                        except Exception:
                            model_health = None
                        if v1_driver.is_health_in_active_backoff(model_health):
                            raise ValueError(f"Model '{mkey}' is currently in backoff")
                if remote_hosts:
                    if cli_name_chk == "grok":
                        raise ValueError(v1_driver.grok_mainline_lock_text())
                    custom_slot_excludes = stack.explicit_slot_exclude_patterns(rule_chk)
                    if (
                        meta_chk.get("disabled_models")
                        or stack._global_exclude_patterns()
                        or custom_slot_excludes
                        or (rule_chk is not None and model_stack._has_provider_policy(rule_chk))
                    ):
                        raise ValueError(
                            f"Cannot enforce disabled/excluded model policy on remote host without --model flag for '{cli_name_chk}'"
                        )
                    remote_backoff = self._remote_native_cli_backoff(cli_name_chk, remote_hosts)
                    if remote_backoff is not None:
                        raise ValueError(f"Model '{remote_backoff.runner_id}' is currently in backoff")
        if profile.id == "mock":
            if telemetry_out is not None:
                telemetry_out.update({
                    "cli": "mock",
                    "binary": profile.binary,
                    "model_id": "",
                    "model_family": "mock",
                    "policy": "native",
                    "dialect": "mock",
                    "quota_bucket": "mock",
                })
            return [profile.binary, "-c", "import sys; print(sys.argv[1])", prompt]

        cli, meta, rule = executor
        if telemetry_out is not None:
            canon_cli = executor_manifest.canonical_cli_name(cli)
            cursor_unified = self._is_unified_cursor(profile.binary) if canon_cli == "cursor-agent" else None
            telem_model = effective_argv_model or (local_effective_model if local_hosts else "")
            rule_fam = (rule.family or "").strip().lower() if rule is not None else ""
            if rule_fam == "any":
                default_fam = "unknown"
            else:
                default_fam = str(
                    (rule_fam if (effective_argv_model and rule_fam) else meta.get("default_family"))
                    or "unknown"
                )
            if effective_argv_model:
                if remote_hosts and canon_cli == "claude" and model_stack._claude_rolling_alias(effective_argv_model):
                    # Rolling Claude aliases (`sonnet`/`opus`/`haiku`/`fable`) are interpreted by the
                    # remote host's own config/env; coordinator bindings cannot confirm remote family.
                    telem_family = "unknown"
                else:
                    telem_family = stack.model_effective_family(
                        canon_cli, telem_model, catalog_family=profile.model_family, default_family=default_fam,
                    )
            elif local_hosts and telem_model:
                telem_family = stack.native_model_family(
                    canon_cli, telem_model, default_family=default_fam,
                )
            elif remote_hosts:
                # Remote omitted-`--model` launch uses the remote host's unconfirmed native default.
                telem_family = "unknown"
            else:
                telem_family = default_fam
            if telem_family.strip().lower() == "any":
                telem_family = "unknown"
            resolved_slot_for_policy = resolved_holder[-1] if resolved_holder else None
            telem_policy = (
                "explicit"
                if ":" in runner_id
                else (
                    model_stack.effective_slot_policy(
                        stack,
                        rule,
                        resolved=resolved_slot_for_policy,
                        unified_cursor=cursor_unified,
                        attempt_id=attempt_id,
                    )
                    if rule is not None
                    else "native"
                )
            )
            telem_dialect = (
                ("unified" if cursor_unified else "legacy")
                if canon_cli == "cursor-agent"
                else (canon_cli or "unknown")
            )
            if not effective_argv_model and remote_hosts and not local_hosts:
                # Remote omitted-`--model` launches must never attribute coordinator-local provider quota buckets.
                telem_bucket = str(
                    model_stack.resolve_quota_bucket(
                        canon_cli,
                        "",
                        slot_rule=None if (":" in runner_id or canon_cli == "omp") else rule,
                        executor_meta=meta,
                    )
                    or ""
                ).strip()
            elif remote_hosts and not local_hosts and canon_cli == "omp" and not model_stack._provider_domain(effective_argv_model):
                telem_bucket = str(
                    model_stack.resolve_quota_bucket(
                        canon_cli,
                        effective_argv_model,
                        slot_rule=None if ":" in runner_id else rule,
                        executor_meta=meta,
                    )
                    or ""
                ).strip()
            else:
                telem_bucket = str(profile.quota_bucket or "").strip()
            telemetry_out.update({
                "cli": canon_cli,
                "binary": profile.binary,
                "model_id": telem_model,
                "model_family": telem_family or "unknown",
                "policy": telem_policy,
                "dialect": telem_dialect,
                "quota_bucket": telem_bucket,
            })
        options = self._configured_options(profile, readonly, cli, meta)
        binary = profile.binary
        if cli == "codex":
            prefix = [binary, "--ask-for-approval", "never", "exec"]
        else:
            prefix = [binary]
        model_flag = meta["model_flag"]
        model_args = [model_flag, profile.model_id] if model_flag and profile.model_id else []
        if "--single" in options:
            options.remove("--single")
            return [*prefix, *options, *model_args, f"--single={prompt}"]
        # AGY treats the next argv after bare --print as the prompt, so a
        # following --dangerously-skip-permissions would be swallowed.
        if cli == "agy" and "--print" in options:
            options.remove("--print")
            return [*prefix, *options, *model_args, f"--print={prompt}"]
        separator = ["--"] if cli == "claude" or prompt.startswith("-") else []
        return [*prefix, *options, *model_args, *separator, prompt]
