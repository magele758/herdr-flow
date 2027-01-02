#!/usr/bin/env python3
"""Pure-stdlib sTLA+ formal verification runner (SANY + TLC baselines + mutations)."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_MANIFEST = ROOT / "formal" / "manifest.json"
DEFAULT_TIMEOUT_SECS = 60

_TLC_EXIT_CODES: dict[int, str] = {
    0: "pass",
    11: "deadlock",
    12: "invariant_violation",
    13: "temporal_violation",
    150: "parse_or_semantic_error",
    151: "config_error",
}

_CFG_SECTION_KEYWORDS = frozenset({
    "CONSTANT",
    "CONSTANTS",
    "SPECIFICATION",
    "INIT",
    "NEXT",
    "INVARIANT",
    "INVARIANTS",
    "PROPERTY",
    "PROPERTIES",
    "CONSTRAINT",
    "CONSTRAINTS",
    "ACTION_CONSTRAINT",
    "ACTION_CONSTRAINTS",
    "SYMMETRY",
    "VIEW",
    "ALIAS",
    "POSTCONDITION",
    "CHECK_DEADLOCK",
    "TYPE",
    "TYPE_CONSTRAINT",
})

_RE_SINGLE_CONST = re.compile(
    r"^(\s*CONSTANTS?\s+)([A-Za-z_][A-Za-z0-9_]*)(\s*=\s*)(.*)$"
)
_RE_CONST_HEADER = re.compile(r"^\s*CONSTANTS?\s*(?:\\\*.*)?$")
_RE_BLOCK_CONST = re.compile(r"^(\s*)([A-Za-z_][A-Za-z0-9_]*)(\s*=\s*)(.*)$")
_RE_VIOLATED_PROP = re.compile(
    r"Error:\s+(?:Invariant|Temporal\s+property|Action\s+property|Property)\s+"
    r"([A-Za-z_][A-Za-z0-9_]*)\s+(?:is|was)\s+violated"
)
_RE_DISTINCT_STATES = re.compile(r"(\d[\d,]*)\s+distinct states found")
_RE_ERROR_LINE = re.compile(
    r"(?:error|semantic\s+error|parse\s+error|exception|violated|deadlock|fatal|abort|could not)",
    re.IGNORECASE,
)


def _is_executable_file(path: Path) -> bool:
    return path.is_file() and os.access(path, os.X_OK)


def _expand_tilde(raw: str, home_dir: Path) -> Path:
    if raw == "~":
        return home_dir
    if raw.startswith("~/") or (os.altsep is not None and raw.startswith(f"~{os.altsep}")):
        return home_dir / raw[2:]
    if raw.startswith("~"):
        return Path(raw).expanduser()
    return Path(raw)


def _has_path_separator(raw: str) -> bool:
    return (
        os.sep in raw
        or "/" in raw
        or (os.altsep is not None and os.altsep in raw)
        or raw.startswith("~")
    )


def discover_stla(
    stla_bin: str | None = None,
    env: Mapping[str, str] | None = None,
    home: Path | None = None,
) -> Path | None:
    """Locate an executable ``stla`` binary following strict precedence."""
    env_map: Mapping[str, str] = os.environ if env is None else env
    home_dir = Path(home) if home is not None else Path.home()
    search_path = env_map.get("PATH", "")

    def _resolve_executable(candidate: str) -> Path | None:
        raw = str(candidate).strip()
        if not raw:
            return None
        expanded = _expand_tilde(raw, home_dir)
        if _has_path_separator(raw):
            return expanded.resolve() if _is_executable_file(expanded) else None
        if _is_executable_file(expanded):
            return expanded.resolve()
        found = shutil.which(raw, path=search_path)
        if found:
            found_path = Path(found)
            if _is_executable_file(found_path):
                return found_path.resolve()
        return None

    if stla_bin is not None and str(stla_bin).strip():
        return _resolve_executable(str(stla_bin))

    env_val = str(env_map.get("HFLOW_STLA_BIN", "")).strip()
    if env_val:
        return _resolve_executable(env_val)

    which_found = shutil.which("stla", path=search_path)
    if which_found:
        which_path = Path(which_found)
        if _is_executable_file(which_path):
            return which_path if which_path.is_absolute() else which_path.resolve()

    local_candidate = home_dir / ".local" / "bin" / "stla"
    if _is_executable_file(local_candidate):
        return local_candidate

    return None


def classify_tlc_exit_code(returncode: int) -> str:
    """Map an sTLA+ TLC process exit code to a stable classification string."""
    return _TLC_EXIT_CODES.get(returncode, f"tlc_error_{returncode}")


def classify_sany_exit_code(returncode: int) -> str:
    """Map an sTLA+ SANY process exit code to a stable classification string."""
    if returncode == 0:
        return "pass"
    if returncode == 255:
        return "syntax_or_module_error"
    return f"sany_error_{returncode}"


def render_cfg_with_constants(base_cfg_text: str, constants: Mapping[str, str]) -> str:
    """Render a TLA+ ``.cfg`` file with constant overrides applied.

    Supports both single-line ``CONSTANT Key = Val`` directives and multi-line
    ``CONSTANTS`` blocks, appending ``CONSTANT <key> = <val>`` for any constant
    not already present in ``base_cfg_text``.
    """
    overrides = {str(k): str(v) for k, v in constants.items()}
    lines = base_cfg_text.splitlines()
    out_lines: list[str] = []
    replaced: set[str] = set()
    in_constants_block = False
    in_block_comment = False

    for line in lines:
        stripped = line.strip()

        if in_block_comment:
            out_lines.append(line)
            if "*)" in stripped:
                in_block_comment = False
            continue

        if stripped.startswith("(*"):
            out_lines.append(line)
            if "*)" not in stripped[2:]:
                in_block_comment = True
            continue

        if not stripped or stripped.startswith(r"\*"):
            out_lines.append(line)
            continue

        single_match = _RE_SINGLE_CONST.match(line)
        if single_match:
            prefix, key, _eq, _rest = single_match.groups()
            in_constants_block = True
            if key in overrides:
                out_lines.append(f"{prefix}{key} = {overrides[key]}")
                replaced.add(key)
            else:
                out_lines.append(line)
            continue

        if _RE_CONST_HEADER.match(line):
            in_constants_block = True
            out_lines.append(line)
            continue

        first_tok = stripped.split(None, 1)[0]
        if first_tok in _CFG_SECTION_KEYWORDS:
            in_constants_block = first_tok in ("CONSTANT", "CONSTANTS")
            out_lines.append(line)
            continue

        if in_constants_block:
            block_match = _RE_BLOCK_CONST.match(line)
            if block_match:
                indent, key, _eq, _rest = block_match.groups()
                if key in overrides:
                    out_lines.append(f"{indent}{key} = {overrides[key]}")
                    replaced.add(key)
                else:
                    out_lines.append(line)
                continue

        out_lines.append(line)

    for key, val in overrides.items():
        if key not in replaced:
            out_lines.append(f"CONSTANT {key} = {val}")

    return "\n".join(out_lines) + "\n"


def extract_violated_properties(output: str) -> list[str]:
    """Extract deduplicated violated invariant/property names in appearance order."""
    seen: set[str] = set()
    violated: list[str] = []
    for match in _RE_VIOLATED_PROP.finditer(output):
        name = match.group(1)
        if name not in seen:
            seen.add(name)
            violated.append(name)
    return violated


def check_mutation_output(
    returncode: int,
    output: str,
    expected_rc: int,
    expected_property: str,
) -> tuple[bool, str]:
    """Verify a negative-control mutation failed with the exact expected code and property."""
    if expected_rc not in (12, 13):
        return (
            False,
            f"invalid expected_rc={expected_rc}; mutations must expect 12 or 13",
        )
    if returncode != expected_rc:
        return (
            False,
            f"expected rc={expected_rc} ({classify_tlc_exit_code(expected_rc)}), "
            f"got rc={returncode} ({classify_tlc_exit_code(returncode)})",
        )
    violated = extract_violated_properties(output)
    if not expected_property or expected_property not in violated:
        return (
            False,
            f"expected violated property {expected_property!r}, saw {violated!r}",
        )
    return (True, "caught")


class _EmptyManifestError(ValueError):
    """The manifest contains no formal specifications to check."""


def load_manifest(manifest_path: Path = DEFAULT_MANIFEST) -> dict[str, Any]:
    """Load and lightly validate the formal verification manifest JSON."""
    path = Path(manifest_path)
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("specs"), list):
        raise ValueError(f"Invalid formal manifest at {path}: expected JSON object with 'specs' list")
    if not data["specs"]:
        raise _EmptyManifestError(f"Invalid formal manifest at {path}: 'specs' list must not be empty")
    for idx, spec in enumerate(data["specs"]):
        if not isinstance(spec, dict):
            raise _EmptyManifestError(f"Invalid formal manifest at {path}: specs[{idx}] must be an object")
        if "cases" in spec and (not isinstance(spec["cases"], list) or len(spec["cases"]) == 0):
            spec_label = spec.get("id") or spec.get("module") or f"specs[{idx}]"
            raise _EmptyManifestError(
                f"Invalid formal manifest at {path}: spec {spec_label!r} 'cases' list must not be empty"
            )
    return data


def select_specs(
    manifest: Mapping[str, Any],
    requested: Sequence[str] | None,
) -> list[dict[str, Any]]:
    """Filter specs by id or module name (case-insensitive), preserving manifest order."""
    all_specs = list(manifest.get("specs") or [])
    if not requested:
        return all_specs

    tokens = [str(tok).strip() for tok in requested if str(tok).strip()]
    if not tokens:
        return all_specs

    key_to_id: dict[str, str] = {}
    valid_ids: list[str] = []
    for spec in all_specs:
        spec_id = str(spec.get("id", ""))
        module = str(spec.get("module", ""))
        if spec_id:
            valid_ids.append(spec_id)
            key_to_id[spec_id.lower()] = spec_id
        if module:
            key_to_id[module.lower()] = spec_id

    matched_ids: set[str] = set()
    unknown: list[str] = []
    for tok in tokens:
        canonical = key_to_id.get(tok.lower())
        if canonical is None:
            unknown.append(tok)
        else:
            matched_ids.add(canonical)

    if unknown:
        valid_str = ", ".join(valid_ids) if valid_ids else "<none>"
        raise ValueError(
            f"Unknown spec(s): {', '.join(unknown)}. Valid spec IDs: {valid_str}"
        )

    return [spec for spec in all_specs if str(spec.get("id", "")) in matched_ids]


def get_stla_version(stla_path: Path, timeout: float = 15.0) -> str | None:
    """Return a concise version string from ``stla -version``, or ``None`` on failure."""
    try:
        proc = subprocess.run(
            [str(stla_path), "-version"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    combined = f"{proc.stdout or ''}\n{proc.stderr or ''}"
    lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
    if not lines:
        return None
    return " | ".join(lines[:2])


def _resolve_manifest_file(raw_path: str, manifest_path: Path) -> Path:
    path = Path(raw_path)
    if path.is_absolute():
        return path
    manifest_dir = Path(manifest_path).resolve().parent
    candidates = (
        manifest_dir.parent / path,
        manifest_dir / path,
        ROOT / path,
    )
    for cand in candidates:
        if cand.exists():
            return cand
    return candidates[0]


def _safe_filename(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_")
    return cleaned or "item"


def _decode_stream(data: str | bytes | None) -> str:
    if data is None:
        return ""
    if isinstance(data, bytes):
        return data.decode("utf-8", errors="replace")
    return data


def _extract_error_snippet(stdout: str, stderr: str, max_lines: int = 8, max_chars: int = 600) -> str:
    combined_lines = [
        ln.strip()
        for ln in f"{stderr}\n{stdout}".splitlines()
        if ln.strip()
    ]
    if not combined_lines:
        return ""
    error_lines = [ln for ln in combined_lines if _RE_ERROR_LINE.search(ln)]
    chosen = error_lines[:max_lines] if error_lines else combined_lines[-max_lines:]
    text = "\n".join(chosen)
    if len(text) > max_chars:
        return text[: max_chars - 3] + "..."
    return text


def _parse_distinct_states(output: str) -> int | None:
    matches = _RE_DISTINCT_STATES.findall(output)
    if not matches:
        return None
    try:
        return int(matches[-1].replace(",", ""))
    except ValueError:
        return None


def _run_tool(
    cmd: list[str],
    *,
    cwd: Path,
    timeout: float,
) -> tuple[int, str, str, float, bool, str | None]:
    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        duration = time.monotonic() - started
        return proc.returncode, proc.stdout or "", proc.stderr or "", duration, False, None
    except subprocess.TimeoutExpired as exc:
        duration = time.monotonic() - started
        return (
            -1,
            _decode_stream(exc.stdout),
            _decode_stream(exc.stderr),
            duration,
            True,
            f"timed out after {timeout}s",
        )
    except OSError as exc:
        duration = time.monotonic() - started
        return -1, "", "", duration, False, str(exc)


def _spec_cases(spec: Mapping[str, Any]) -> list[dict[str, Any]]:
    raw_cases = spec.get("cases")
    if raw_cases is None:
        return [{"id": "baseline", "constants": {}}]
    if not isinstance(raw_cases, list) or not raw_cases:
        spec_label = spec.get("id") or spec.get("module") or "<spec>"
        raise _EmptyManifestError(f"Invalid formal manifest spec {spec_label!r}: 'cases' list must not be empty")
    return [dict(c) for c in raw_cases]


def _run_sany(stla: Path, tla_path: Path, timeout: float) -> dict[str, Any]:
    cwd = tla_path.parent if tla_path.parent.is_dir() else ROOT
    rc, stdout, stderr, duration, timed_out, exec_err = _run_tool(
        [str(stla), "sany", str(tla_path)],
        cwd=cwd,
        timeout=timeout,
    )
    if timed_out:
        return {
            "ok": False,
            "returncode": -1,
            "classification": "timeout",
            "duration_secs": round(duration, 3),
            "error": exec_err or f"timed out after {timeout}s",
        }
    if exec_err is not None:
        return {
            "ok": False,
            "returncode": -1,
            "classification": "exec_error",
            "duration_secs": round(duration, 3),
            "error": exec_err,
        }
    classification = classify_sany_exit_code(rc)
    ok = rc == 0
    result: dict[str, Any] = {
        "ok": ok,
        "returncode": rc,
        "classification": classification,
        "duration_secs": round(duration, 3),
    }
    if not ok:
        snippet = _extract_error_snippet(stdout, stderr)
        if snippet:
            result["error"] = snippet
    return result


def _run_tlc(
    stla: Path,
    tla_path: Path,
    cfg_file: Path,
    meta_dir: Path,
    timeout: float,
) -> tuple[int, str, str, float, bool, str | None]:
    cwd = tla_path.parent if tla_path.parent.is_dir() else ROOT
    cmd = [
        str(stla),
        "tlc",
        "-workers",
        "1",
        "-noGenerateSpecTE",
        "-metadir",
        str(meta_dir),
        "-config",
        str(cfg_file),
        str(tla_path),
    ]
    return _run_tool(cmd, cwd=cwd, timeout=timeout)


def _run_baseline_case(
    stla: Path,
    tla_path: Path,
    base_cfg_path: Path,
    case: Mapping[str, Any],
    *,
    tmp_dir: Path,
    tag: str,
    timeout: float,
) -> dict[str, Any]:
    case_id = str(case.get("id") or tag)
    constants = dict(case.get("constants") or {})
    if not base_cfg_path.is_file():
        return {
            "id": case_id,
            "ok": False,
            "returncode": -1,
            "classification": "missing_file",
            "distinct_states": None,
            "violated_properties": [],
            "duration_secs": 0.0,
            "error": f"config file not found: {base_cfg_path}",
        }

    base_cfg_text = base_cfg_path.read_text(encoding="utf-8")
    rendered_cfg = render_cfg_with_constants(base_cfg_text, constants)
    cfg_file = tmp_dir / f"{tag}.cfg"
    cfg_file.write_text(rendered_cfg, encoding="utf-8")
    meta_dir = tmp_dir / f"meta_{tag}"
    meta_dir.mkdir(parents=True, exist_ok=True)

    rc, stdout, stderr, duration, timed_out, exec_err = _run_tlc(
        stla, tla_path, cfg_file, meta_dir, timeout
    )
    if timed_out:
        return {
            "id": case_id,
            "ok": False,
            "returncode": -1,
            "classification": "timeout",
            "distinct_states": None,
            "violated_properties": [],
            "duration_secs": round(duration, 3),
            "error": exec_err or f"timed out after {timeout}s",
        }
    if exec_err is not None:
        return {
            "id": case_id,
            "ok": False,
            "returncode": -1,
            "classification": "exec_error",
            "distinct_states": None,
            "violated_properties": [],
            "duration_secs": round(duration, 3),
            "error": exec_err,
        }

    combined = f"{stdout}\n{stderr}"
    classification = classify_tlc_exit_code(rc)
    distinct_states = _parse_distinct_states(combined)
    violated = extract_violated_properties(combined)
    ok = rc == 0
    result: dict[str, Any] = {
        "id": case_id,
        "ok": ok,
        "returncode": rc,
        "classification": classification,
        "distinct_states": distinct_states,
        "violated_properties": violated,
        "duration_secs": round(duration, 3),
    }
    if not ok:
        snippet = _extract_error_snippet(stdout, stderr)
        if snippet:
            result["error"] = snippet
    return result


def _run_mutation_case(
    stla: Path,
    tla_path: Path,
    base_cfg_path: Path,
    mutation: Mapping[str, Any],
    *,
    tmp_dir: Path,
    tag: str,
    timeout: float,
) -> dict[str, Any]:
    mut_id = str(mutation.get("id") or tag)
    constants = dict(mutation.get("constants") or {})
    expected_rc = int(mutation.get("expected_rc", -1))
    expected_property = str(mutation.get("expected_property") or "")

    if not base_cfg_path.is_file():
        return {
            "id": mut_id,
            "ok": False,
            "caught": False,
            "returncode": -1,
            "expected_rc": expected_rc,
            "classification": "missing_file",
            "expected_property": expected_property,
            "violated_properties": [],
            "reason": f"config file not found: {base_cfg_path}",
            "duration_secs": 0.0,
        }

    base_cfg_text = base_cfg_path.read_text(encoding="utf-8")
    rendered_cfg = render_cfg_with_constants(base_cfg_text, constants)
    cfg_file = tmp_dir / f"{tag}.cfg"
    cfg_file.write_text(rendered_cfg, encoding="utf-8")
    meta_dir = tmp_dir / f"meta_{tag}"
    meta_dir.mkdir(parents=True, exist_ok=True)

    rc, stdout, stderr, duration, timed_out, exec_err = _run_tlc(
        stla, tla_path, cfg_file, meta_dir, timeout
    )
    if timed_out:
        return {
            "id": mut_id,
            "ok": False,
            "caught": False,
            "returncode": -1,
            "expected_rc": expected_rc,
            "classification": "timeout",
            "expected_property": expected_property,
            "violated_properties": [],
            "reason": exec_err or f"timed out after {timeout}s",
            "duration_secs": round(duration, 3),
        }
    if exec_err is not None:
        return {
            "id": mut_id,
            "ok": False,
            "caught": False,
            "returncode": -1,
            "expected_rc": expected_rc,
            "classification": "exec_error",
            "expected_property": expected_property,
            "violated_properties": [],
            "reason": exec_err,
            "duration_secs": round(duration, 3),
        }

    combined = f"{stdout}\n{stderr}"
    classification = classify_tlc_exit_code(rc)
    violated = extract_violated_properties(combined)
    caught, reason = check_mutation_output(rc, combined, expected_rc, expected_property)
    result: dict[str, Any] = {
        "id": mut_id,
        "ok": caught,
        "caught": caught,
        "returncode": rc,
        "expected_rc": expected_rc,
        "classification": classification,
        "expected_property": expected_property,
        "violated_properties": violated,
        "reason": reason,
        "duration_secs": round(duration, 3),
    }
    if not caught:
        snippet = _extract_error_snippet(stdout, stderr)
        if snippet:
            result["error"] = snippet
    return result


def run_checks(
    manifest_path: Path = DEFAULT_MANIFEST,
    *,
    specs: Sequence[str] | None = None,
    skip_mutations: bool = False,
    require_stla: bool = False,
    stla_bin: str | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECS,
    env: Mapping[str, str] | None = None,
    home: Path | None = None,
) -> tuple[int, dict[str, Any]]:
    """Run SANY, baseline TLC cases, and negative-control mutations for selected specs."""
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"timeout must be a positive number, got {timeout!r}")

    manifest_file = Path(manifest_path)
    try:
        manifest = load_manifest(manifest_file)
    except _EmptyManifestError as exc:
        return 1, {"ok": False, "status": "invalid_manifest", "error": str(exc)}
    selected_specs = select_specs(manifest, specs)
    stla = discover_stla(stla_bin=stla_bin, env=env, home=home)

    if stla is None:
        baselines_total = sum(len(_spec_cases(s)) for s in selected_specs)
        mutations_total = sum(len(s.get("mutations") or []) for s in selected_specs)
        status = "missing_stla" if require_stla else "skipped_no_stla"
        ok = not require_stla
        report: dict[str, Any] = {
            "ok": ok,
            "status": status,
            "manifest": str(manifest_file),
            "sync_commit": manifest.get("sync_commit"),
            "stla_bin": None,
            "stla_version": None,
            "skip_mutations": bool(skip_mutations),
            "specs": [
                {
                    "id": str(s.get("id", "")),
                    "module": str(s.get("module", "")),
                    "tla": str(s.get("tla", "")),
                    "cfg": str(s.get("cfg", "")),
                    "ok": ok,
                    "status": status,
                }
                for s in selected_specs
            ],
            "summary": {
                "specs_total": len(selected_specs),
                "specs_passed": 0,
                "sany_passed": 0,
                "sany_failed": 0,
                "baselines_total": baselines_total,
                "baselines_passed": 0,
                "baselines_failed": 0,
                "mutations_total": mutations_total,
                "mutations_caught": 0,
                "mutations_missed": 0,
                "mutations_skipped": mutations_total,
            },
        }
        if require_stla:
            report["error"] = (
                "stla executable not found (checked --stla-bin, HFLOW_STLA_BIN, "
                "PATH, and ~/.local/bin/stla)"
            )
            return 1, report
        return 0, report

    started = time.monotonic()
    stla_version = get_stla_version(stla, timeout=min(15.0, float(timeout)))

    specs_passed = 0
    sany_passed = 0
    sany_failed = 0
    baselines_total = 0
    baselines_passed = 0
    baselines_failed = 0
    mutations_total = 0
    mutations_caught = 0
    mutations_missed = 0
    mutations_skipped = 0
    spec_reports: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory(prefix="hflow-stla-") as tmp_root:
        tmp_dir = Path(tmp_root)
        for spec_idx, spec in enumerate(selected_specs):
            spec_id = str(spec.get("id", f"spec_{spec_idx}"))
            module_name = str(spec.get("module", ""))
            tla_path = _resolve_manifest_file(str(spec["tla"]), manifest_file)
            default_cfg_path = _resolve_manifest_file(str(spec["cfg"]), manifest_file)
            safe_spec = _safe_filename(spec_id)

            sany_res = _run_sany(stla, tla_path, timeout=float(timeout))
            if sany_res["ok"]:
                sany_passed += 1
            else:
                sany_failed += 1

            case_results: list[dict[str, Any]] = []
            for case_idx, case in enumerate(_spec_cases(spec)):
                baselines_total += 1
                case_cfg_raw = case.get("cfg")
                case_cfg_path = (
                    _resolve_manifest_file(str(case_cfg_raw), manifest_file)
                    if case_cfg_raw
                    else default_cfg_path
                )
                case_id = str(case.get("id") or f"case_{case_idx}")
                tag = f"{spec_idx}_{safe_spec}_case_{case_idx}_{_safe_filename(case_id)}"
                case_res = _run_baseline_case(
                    stla,
                    tla_path,
                    case_cfg_path,
                    case,
                    tmp_dir=tmp_dir,
                    tag=tag,
                    timeout=float(timeout),
                )
                case_results.append(case_res)
                if case_res["ok"]:
                    baselines_passed += 1
                else:
                    baselines_failed += 1

            raw_mutations = list(spec.get("mutations") or [])
            mutations_total += len(raw_mutations)
            mutation_results: list[dict[str, Any]] = []
            if skip_mutations:
                mutations_skipped += len(raw_mutations)
            else:
                for mut_idx, mut in enumerate(raw_mutations):
                    mut_cfg_raw = mut.get("cfg")
                    mut_cfg_path = (
                        _resolve_manifest_file(str(mut_cfg_raw), manifest_file)
                        if mut_cfg_raw
                        else default_cfg_path
                    )
                    mut_id = str(mut.get("id") or f"mutation_{mut_idx}")
                    tag = f"{spec_idx}_{safe_spec}_mut_{mut_idx}_{_safe_filename(mut_id)}"
                    mut_res = _run_mutation_case(
                        stla,
                        tla_path,
                        mut_cfg_path,
                        mut,
                        tmp_dir=tmp_dir,
                        tag=tag,
                        timeout=float(timeout),
                    )
                    mutation_results.append(mut_res)
                    if mut_res["caught"]:
                        mutations_caught += 1
                    else:
                        mutations_missed += 1

            spec_ok = (
                sany_res["ok"]
                and len(case_results) > 0
                and all(c["ok"] for c in case_results)
                and all(m["ok"] for m in mutation_results)
            )
            if spec_ok:
                specs_passed += 1

            spec_reports.append(
                {
                    "id": spec_id,
                    "module": module_name,
                    "tla": str(spec.get("tla", "")),
                    "cfg": str(spec.get("cfg", "")),
                    "ok": spec_ok,
                    "status": "passed" if spec_ok else "failed",
                    "sany": sany_res,
                    "cases": case_results,
                    "mutations": mutation_results,
                }
            )

    total_duration = time.monotonic() - started
    ok = (
        len(selected_specs) > 0
        and baselines_total > 0
        and specs_passed == len(selected_specs)
        and sany_failed == 0
        and baselines_failed == 0
        and mutations_missed == 0
    )
    status = "passed" if ok else "failed"

    report = {
        "ok": ok,
        "status": status,
        "manifest": str(manifest_file),
        "sync_commit": manifest.get("sync_commit"),
        "stla_bin": str(stla),
        "stla_version": stla_version,
        "skip_mutations": bool(skip_mutations),
        "duration_secs": round(total_duration, 3),
        "specs": spec_reports,
        "summary": {
            "specs_total": len(selected_specs),
            "specs_passed": specs_passed,
            "sany_passed": sany_passed,
            "sany_failed": sany_failed,
            "baselines_total": baselines_total,
            "baselines_passed": baselines_passed,
            "baselines_failed": baselines_failed,
            "mutations_total": mutations_total,
            "mutations_caught": mutations_caught,
            "mutations_missed": mutations_missed,
            "mutations_skipped": mutations_skipped,
        },
    }
    return (0 if ok else 1), report


def _positive_float(raw: str) -> float:
    try:
        value = float(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid float value: {raw!r}") from exc
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError(f"must be > 0, got {raw!r}")
    return value


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for ``scripts/formal_check.py``."""
    parser = argparse.ArgumentParser(
        description="Run sTLA+ formal verification (SANY + TLC baselines + negative mutations)."
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=DEFAULT_MANIFEST,
        help=f"Path to formal manifest JSON (default: {DEFAULT_MANIFEST.relative_to(ROOT)})",
    )
    parser.add_argument(
        "--spec",
        action="append",
        dest="specs",
        default=None,
        metavar="ID",
        help="Spec ID or module name to run (repeatable; default: all registered specs)",
    )
    parser.add_argument(
        "--skip-mutations",
        action="store_true",
        help="Run SANY and baseline TLC checks only (skip negative-control mutations)",
    )
    parser.add_argument(
        "--require-stla",
        action="store_true",
        help="Exit non-zero if stla is unavailable instead of skipping gracefully",
    )
    parser.add_argument(
        "--stla-bin",
        default=None,
        metavar="PATH",
        help="Explicit path or executable name for stla (overrides HFLOW_STLA_BIN and PATH)",
    )
    parser.add_argument(
        "--timeout",
        type=_positive_float,
        default=DEFAULT_TIMEOUT_SECS,
        metavar="SECS",
        help=f"Per-invocation timeout in seconds (default: {DEFAULT_TIMEOUT_SECS})",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        dest="list_specs",
        help="List registered formal specs and exit 0 without requiring stla",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON output",
    )
    return parser


def _covered_file_paths(covered_files: Sequence[Any]) -> list[str]:
    paths: list[str] = []
    for entry in covered_files:
        if isinstance(entry, Mapping):
            raw = str(entry.get("path", "")).strip()
            if raw:
                paths.append(raw)
        elif isinstance(entry, str) and entry.strip():
            paths.append(entry.strip())
    return paths


def _build_list_report(
    manifest: Mapping[str, Any],
    selected_specs: Sequence[Mapping[str, Any]],
    manifest_path: Path,
) -> dict[str, Any]:
    items: list[dict[str, Any]] = []
    for spec in selected_specs:
        items.append(
            {
                "id": str(spec.get("id", "")),
                "module": str(spec.get("module", "")),
                "tla": str(spec.get("tla", "")),
                "cfg": str(spec.get("cfg", "")),
                "covered_files": list(spec.get("covered_files") or []),
                "baselines_count": len(_spec_cases(spec)),
                "mutations_count": len(spec.get("mutations") or []),
                "sync_commit": spec.get("sync_commit") or manifest.get("sync_commit"),
            }
        )
    return {
        "ok": True,
        "status": "listed",
        "manifest": str(manifest_path),
        "sync_commit": manifest.get("sync_commit"),
        "specs_total": len(items),
        "specs": items,
    }


def _format_list_human(report: Mapping[str, Any]) -> str:
    sync_commit = report.get("sync_commit") or "unknown"
    specs = report.get("specs") or []
    lines = [f"Formal specs (sync_commit={sync_commit}, total={len(specs)}):"]
    for spec in specs:
        lines.append(f"  - {spec['id']} ({spec['module']})")
        lines.append(f"      tla: {spec['tla']}")
        lines.append(
            f"      baselines: {spec['baselines_count']}, mutations: {spec['mutations_count']}"
        )
        covered = _covered_file_paths(spec.get("covered_files") or [])
        if covered:
            lines.append(f"      covered_files: {', '.join(covered)}")
    return "\n".join(lines)


def _format_run_human(report: Mapping[str, Any]) -> str:
    status = str(report.get("status", ""))
    summary = report.get("summary") or {}

    if status == "missing_stla":
        return f"Formal verification FAILED (missing_stla): {report.get('error', 'stla not found')}"
    if status == "invalid_manifest":
        return f"Formal verification FAILED (invalid_manifest): {report['error']}"
    if status == "skipped_no_stla":
        total = summary.get("specs_total", len(report.get("specs") or []))
        return (
            f"Formal verification SKIPPED (skipped_no_stla): "
            f"stla not found; {total} spec(s) registered."
        )

    lines: list[str] = []
    version = report.get("stla_version") or report.get("stla_bin") or "stla"
    sync_commit = report.get("sync_commit") or "unknown"
    lines.append(f"Formal verification ({version}; sync_commit={sync_commit}):")

    for spec in report.get("specs") or []:
        tag = "PASS" if spec.get("ok") else "FAIL"
        lines.append(f"  [{tag}] {spec['id']} ({spec['module']})")

        sany = spec.get("sany") or {}
        sany_tag = "PASS" if sany.get("ok") else "FAIL"
        lines.append(
            f"      SANY: {sany_tag} (rc={sany.get('returncode')}, "
            f"{sany.get('classification')}, {sany.get('duration_secs')}s)"
        )
        if not sany.get("ok") and sany.get("error"):
            for err_ln in str(sany["error"]).splitlines():
                lines.append(f"        {err_ln}")

        for case in spec.get("cases") or []:
            c_tag = "PASS" if case.get("ok") else "FAIL"
            states = case.get("distinct_states")
            states_s = f", states={states}" if states is not None else ""
            lines.append(
                f"      CASE {case['id']}: {c_tag} (rc={case.get('returncode')}, "
                f"{case.get('classification')}{states_s}, {case.get('duration_secs')}s)"
            )
            if not case.get("ok") and case.get("error"):
                for err_ln in str(case["error"]).splitlines():
                    lines.append(f"        {err_ln}")

        if report.get("skip_mutations"):
            lines.append("      MUTATIONS: SKIPPED")
        else:
            for mut in spec.get("mutations") or []:
                m_tag = "CAUGHT" if mut.get("caught") else "MISSED"
                lines.append(
                    f"      MUTATION {mut['id']}: {m_tag} "
                    f"(rc={mut.get('returncode')}/{mut.get('expected_rc')}, "
                    f"expected={mut.get('expected_property')}, "
                    f"violated={mut.get('violated_properties')}, "
                    f"{mut.get('duration_secs')}s) -- {mut.get('reason')}"
                )
                if not mut.get("caught") and mut.get("error"):
                    for err_ln in str(mut["error"]).splitlines():
                        lines.append(f"        {err_ln}")

    verdict = "PASS" if report.get("ok") else "FAIL"
    lines.append(
        f"Summary: {verdict} -- "
        f"specs {summary.get('specs_passed', 0)}/{summary.get('specs_total', 0)}, "
        f"sany {summary.get('sany_passed', 0)}/{summary.get('specs_total', 0)}, "
        f"baselines {summary.get('baselines_passed', 0)}/{summary.get('baselines_total', 0)}, "
        f"mutations caught={summary.get('mutations_caught', 0)} "
        f"missed={summary.get('mutations_missed', 0)} "
        f"skipped={summary.get('mutations_skipped', 0)} "
        f"in {report.get('duration_secs', 0.0)}s"
    )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for sTLA+ formal verification."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        if args.list_specs:
            manifest = load_manifest(args.manifest)
            selected = select_specs(manifest, args.specs)
            report = _build_list_report(manifest, selected, args.manifest)
            if args.as_json:
                print(json.dumps(report, ensure_ascii=False, indent=2))
            else:
                print(_format_list_human(report))
            return 0

        rc, report = run_checks(
            manifest_path=args.manifest,
            specs=args.specs,
            skip_mutations=args.skip_mutations,
            require_stla=args.require_stla,
            stla_bin=args.stla_bin,
            timeout=args.timeout,
        )
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        if args.as_json:
            status = "invalid_manifest" if isinstance(exc, _EmptyManifestError) else "error"
            print(
                json.dumps(
                    {"ok": False, "status": status, "error": str(exc)},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(f"error: {exc}", file=sys.stderr)
        return 1

    if args.as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(_format_run_human(report))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
