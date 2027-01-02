"""Loopback configuration center UI and API for Herdr Flow executors, models, slots, repo rules, execution profiles, and SRE webhooks.

Pure Python 3.10+ standard library only. Persists executor and model configurations
into `$HFLOW_HOME/config.json` without editing source code.
"""

from __future__ import annotations

import json
import math
import os
import re
import secrets
import shutil
import signal
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import parse_qsl, urlsplit

from . import contracts, executor_manifest, model_stack, notify_sound, repo_rules, sre_bridge
from .contracts import hflow_home


_ID = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}\Z", re.ASCII)
_COMPUTE_HOST = re.compile(r"[A-Za-z0-9_*:?][A-Za-z0-9_*.:?@-]{0,127}\Z")
_COMPUTE_POOL_FIELDS = {
    "enabled", "mode", "hosts", "exclude_hosts", "max_slots", "ui_host", "verify_host",
    "shard_verify", "verify_cache_enabled", "fallback_local",
}
_SRE_WEBHOOK_FIELDS = ('enabled', 'url', 'token_env', 'token_file', 'timeout_secs', 'node_map', 'notify_on_doctor')
_SRE_SECRET_KEYS = frozenset({"token", "webhook_token", "secret", "password", "bearer", "authorization"})
_URL_TEXT_RE = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://[^\s\"'<>]+")
_QUERY_SECRET_RE = re.compile(
    r"(?i)(^|[?&;])("
    r"(?:access_)?token|api[_-]?key|apikey|client_assertion|session[_-]?id|"
    r"signature|password|passwd|authorization|credential|secret|jwt|auth|pwd|sig|key"
    r")=[^&\s#]+"
)
_MODEL_ID = re.compile(r"[\w./:@=,\[\]-]{1,512}\Z")
_BOOL_FIELDS = {"enabled", "supports_add_dir", "supports_readonly"}
_ARG_FIELDS = {"extra_args", "headless_args"}
_TEXT_FIELDS = {"bin", "label", "model_flag", "default_family", "quota_bucket"}
_EXECUTION_PROFILE_FIELDS = {
    "profile",
    "local_max_concurrent",
    "race_candidates",
    "speculative_repair",
    "speculative_repair_runners",
    "speculative_repair_mode",
    "speculative_repair_min_score",
    "min_race_quality_score",
    "min_quality_reliability",
    "parallel_qa",
    "parallel_worktree_prep",
}
_EXECUTION_PROFILE_INTS = {
    "local_max_concurrent": (1, 64),
    "race_candidates": (2, 64),
    "speculative_repair_runners": (2, 4),
}
_EXECUTION_PROFILE_FLOATS = {
    "speculative_repair_min_score": (0.0, 1.0),
    "min_race_quality_score": (0.0, 1.0),
    "min_quality_reliability": (0.0, 1.0),
}
_PROFILE_LOCK_KEYS = {"allow_fast_models", "local_only"}
# ponytail: one process-wide edit lock; use a shared file lock if other writers need coordination.
_EDIT_LOCK = threading.Lock()


def _config_file(config_path: Path | None) -> Path:
    return Path(config_path if config_path is not None else hflow_home() / "config.json").expanduser().resolve()


def _read_config(path: Path) -> dict[str, Any]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except ValueError as exc:
        raise ValueError(f"Cannot parse {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"Expected an object in {path}")
    return raw


def _object(mapping: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    value = mapping.get(key, {})
    if not isinstance(value, dict):
        raise ValueError(f"{key} must be an object")
    return value


def _section(mapping: dict[str, Any], key: str) -> dict[str, Any]:
    _object(mapping, key)
    return mapping.setdefault(key, {})


def _model_key(value: Any) -> str:
    if isinstance(value, Mapping):
        value = value.get("model_id")
    return value.strip().lower() if isinstance(value, str) else ""


def _model_registrable(cli: str, model: Any, meta: Mapping[str, Any], *, disabled: bool, stack: Any) -> bool:
    """Return whether register_model_slot would accept this catalog row without force."""
    if not bool(meta.get("enabled", True)) or disabled:
        return False
    model_id = str(getattr(model, "model_id", "") or "")
    if cli == "cursor-agent" and model_stack.is_banned_cursor_model(model_id):
        return False
    if cli == "grok":
        context_tokens = getattr(model, "context_tokens", None)
        if model_stack.is_disallowed_grok_model(model_id, context_tokens=context_tokens):
            return False
        catalog_check = getattr(model_stack, "_is_disallowed_catalog_grok_model", None)
        if callable(catalog_check) and catalog_check(model):
            return False
        family = str(getattr(model, "family", "") or "").strip().lower()
        if family and family != "grok":
            return False
        if bool(getattr(model, "fast", False)):
            return False
    reason_fn = getattr(stack, "_configured_model_disabled_reason", None)
    if not callable(reason_fn):
        reason_fn = getattr(stack, "disabled_model_reason", None)
    if callable(reason_fn) and reason_fn(cli, model_id):
        return False
    return True


def _manifest_fields(cli: str, manifests: Mapping[str, Any]) -> dict[str, Any]:
    manifest = manifests.get(cli)
    if manifest is None:
        return {"manifest_source": "", "deprecated_flags": [], "runtime_reject_flags": []}
    probes = manifest.capability_probes
    return {
        "manifest_source": manifest.source,
        "deprecated_flags": list(probes.deprecated_flags),
        "runtime_reject_flags": list(probes.runtime_reject_flags),
    }


def _literal_lock(patterns: Any) -> bool:
    items = [str(item).strip() for item in (patterns or ()) if str(item).strip()]
    return bool(items) and all("*" not in item and "?" not in item for item in items)


def _pin_in_catalog(catalog: Any, cli: str, pin: str) -> bool:
    if not pin or catalog is None:
        return False
    entry = catalog.cli_entry(cli)
    if entry is None:
        return False
    checker = getattr(model_stack, "_catalog_contains_model", None)
    if callable(checker):
        return bool(checker(entry, pin))
    target = pin.strip().lower()
    return any(str(model.model_id).lower() == target for model in (entry.models or ()))


def _detect_drifts(stack: Any) -> list[dict[str, Any]]:
    fn = getattr(model_stack, "detect_model_drifts", None)
    if not callable(fn):
        return []
    try:
        result = fn(stack)
    except TypeError:
        result = fn()
    if not result:
        return []
    return [item for item in result if isinstance(item, dict)]


_REGISTER_MODEL_SLOT_FIELDS = {
    "cli", "model_id", "slot", "tier", "policy", "add_to_tier", "tier_position",
    "extra_tiers", "include_patterns", "overwrite", "force",
}


def _unregistered_models(active_stack: Any) -> list[dict[str, Any]]:
    fn = getattr(model_stack, "discover_unregistered_models", None)
    if not callable(fn):
        return []
    try:
        result = fn(active_stack)
    except Exception:
        return []
    if not isinstance(result, list):
        return []
    return [item for item in result if isinstance(item, dict)]


_SLOT_POLICIES = frozenset({"track_latest", "track_family", "pin", "canary", "native"})
_SLOT_MODES = _SLOT_POLICIES | {"adaptive"}
_BINDING_KEYS = (
    "policy", "lineage", "previous_stable", "canary_model", "canary_ratio",
    "allow_providers", "deny_providers",
)


def _infer_slot_policy(rule: Any, pin: str) -> str:
    fn = getattr(rule, "effective_policy", None)
    if callable(fn):
        try:
            value = fn(pinned=bool(pin))
        except TypeError:
            value = fn()
        if isinstance(value, str) and value.strip():
            return value.strip()
    if pin:
        return "pin"
    if getattr(rule, "prefer_native", False):
        return "native"
    if getattr(rule, "lineage", "") or getattr(rule, "subfamilies", ()) or getattr(rule, "include_patterns", ()):
        return "track_family"
    return "track_latest"


def _as_str_list(value: Any) -> list[str]:
    if isinstance(value, str):
        text = value.strip()
        return [text] if text else []
    if isinstance(value, (list, tuple)):
        return [str(item).strip() for item in value if str(item).strip()]
    return []


def _stored_executor_value(cfg: Mapping[str, Any], cli: str, key: str) -> Any:
    executors = cfg.get("executors")
    if not isinstance(executors, Mapping):
        return None
    found = None
    for name, value in executors.items():
        if model_stack._normalize_cli_name(str(name)) != cli or not isinstance(value, Mapping):
            continue
        if key in value:
            found = value.get(key)
            if str(name) == cli:
                return found
    return found


def _adapt_events(cfg_file: Path) -> list[dict[str, Any]]:
    try:
        from . import adapt_hooks
        events = adapt_hooks.list_adapt_events(hflow_home=cfg_file.parent, limit=20)
    except Exception:
        return []
    if not isinstance(events, list):
        return []
    return [item for item in events if isinstance(item, dict)]


def _zombie_disabled_models(cli: str, meta: Mapping[str, Any], catalog: Any) -> list[dict[str, str]]:
    entry = catalog.cli_entry(cli) if catalog is not None else None
    visible = {_model_key(model.model_id) for model in (entry.models if entry else ())}
    custom = {_model_key(item) for item in meta.get("custom_models", [])}
    zombies: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in meta.get("disabled_models", []):
        key = _model_key(item)
        if not key or key in visible or key in custom or key in seen:
            continue
        seen.add(key)
        model_id = item.strip() if isinstance(item, str) else key
        zombies.append({"cli": cli, "model_id": model_id})
    return zombies


def _execution_profile_env_override() -> str:
    """Return the profile forced by HFLOW_TURBO / HFLOW_PROFILE, else '' (profile wins)."""
    forced = ""
    raw_turbo = os.environ.get(contracts.ENV_HFLOW_TURBO)
    if raw_turbo is not None and raw_turbo.strip():
        norm = raw_turbo.strip().lower()
        if norm in {"1", "true", "yes", "on", "turbo"}:
            forced = "turbo"
        elif norm in {"0", "false", "no", "off", "balanced"}:
            forced = "balanced"
    raw_profile = os.environ.get(contracts.ENV_HFLOW_PROFILE)
    if raw_profile is not None and raw_profile.strip():
        norm = raw_profile.strip().lower()
        if norm in contracts.EXECUTION_PROFILES:
            forced = norm
    return forced


def _execution_profile_state(cfg: Mapping[str, Any]) -> dict[str, Any]:
    resolved = contracts.execution_profile_config(dict(cfg))
    return {
        "profile": resolved["profile"],
        "local_max_concurrent": resolved["local_max_concurrent"],
        "race_candidates": resolved["race_candidates"],
        "speculative_repair": resolved["speculative_repair"],
        "speculative_repair_runners": resolved["speculative_repair_runners"],
        "speculative_repair_mode": resolved["speculative_repair_mode"],
        "speculative_repair_modes": list(contracts.SPECULATIVE_REPAIR_MODES),
        "speculative_repair_min_score": resolved["speculative_repair_min_score"],
        "min_race_quality_score": resolved["min_race_quality_score"],
        "min_quality_reliability": resolved["min_quality_reliability"],
        "parallel_qa": resolved["parallel_qa"],
        "parallel_worktree_prep": resolved["parallel_worktree_prep"],
        "local_only": True,
        "allow_fast_models": False,
        "options": list(contracts.EXECUTION_PROFILES),
        "env_override": _execution_profile_env_override(),
    }


def _state(cfg_file: Path, cfg: dict[str, Any], rules_home: Path | None, *, refresh: bool = False) -> dict[str, Any]:
    catalog_file = cfg_file.with_name("model-catalog.json")
    metadata = model_stack.executor_metadata(cfg)
    manifests = executor_manifest.load_executor_manifests(hflow_home=cfg_file.parent, config=cfg)
    stack = model_stack.ModelStack(config=cfg, catalog_file=catalog_file)
    active_catalog = stack.catalog(refresh=refresh)
    # Merge custom models the same way as the resolver, without hiding disabled rows from the editor.
    # Keep the real model_stack so catalog filtering still honors global_exclude_patterns.
    visible_cfg = {"executors": {cli: {**meta, "enabled": True, "disabled_models": []}
                                 for cli, meta in metadata.items()},
                   "model_stack": cfg.get("model_stack") if isinstance(cfg.get("model_stack"), dict) else {}}
    visible_catalog = model_stack.ModelStack(config=visible_cfg, catalog_file=catalog_file).catalog()
    executors = []
    for cli, meta in metadata.items():
        entry = visible_catalog.cli_entry(cli) if visible_catalog is not None else None
        disabled = {_model_key(x) for x in meta.get("disabled_models", [])}
        custom = {_model_key(x) for x in meta.get("custom_models", [])}
        models = [{**model.to_dict(), "disabled": _model_key(model.model_id) in disabled,
                   "custom": _model_key(model.model_id) in custom,
                   "registrable": _model_registrable(
                       cli, model, meta, disabled=_model_key(model.model_id) in disabled, stack=stack)}
                  for model in (entry.models if entry else [])]
        zombies = _zombie_disabled_models(cli, meta, visible_catalog)
        executors.append({"id": cli, **meta, **_manifest_fields(cli, manifests),
                          "installed": bool(shutil.which(str(meta["bin"]))),
                          "models": models, "version": entry.version if entry else "",
                          "discovery_error": entry.error if entry else "",
                          "default_model": entry.default_model if entry else "",
                          "allow_providers": _as_str_list(_stored_executor_value(cfg, cli, "allow_providers")),
                          "deny_providers": _as_str_list(_stored_executor_value(cfg, cli, "deny_providers")),
                          "zombie_disabled_models": zombies})
    ms = _object(cfg, "model_stack")
    pins = _object(ms, "pins")
    raw_slots = _object(ms, "slots")
    customized_slots = {model_stack.canonical_slot(str(k)) for k in raw_slots}
    active_stack = model_stack.ModelStack(config=cfg, catalog_file=catalog_file)
    slots = []
    rules = stack.rules()
    catalog_for_pins = active_catalog or visible_catalog or model_stack.CatalogSnapshot()
    for name, rule in rules.items():
        pin = pins.get(name) or ""
        candidates = active_catalog.models_for(rule.cli) if active_catalog and metadata.get(rule.cli, {}).get("enabled") else []
        policy = _infer_slot_policy(rule, pin)
        lineage = str(getattr(rule, "lineage", "") or "")
        previous_stable = str(getattr(rule, "previous_stable", "") or "")
        canary_model = str(getattr(rule, "canary_model", "") or "")
        canary_ratio = getattr(rule, "canary_ratio", 0.0)
        try:
            canary_ratio = float(canary_ratio)
        except (TypeError, ValueError):
            canary_ratio = 0.0
        allow_providers = list(getattr(rule, "allow_providers", ()) or ())
        deny_providers = list(getattr(rule, "deny_providers", ()) or ())
        binding = {
            "policy": policy,
            "lineage": lineage,
            "previous_stable": previous_stable,
            "canary_model": canary_model,
            "canary_ratio": canary_ratio,
            "allow_providers": allow_providers,
            "deny_providers": deny_providers,
        }
        slots.append({**rule.to_dict(), "slot": name,
                      "tier": stack.effective_slot_tier(name, default=rule.tier),
                      "builtin": name in model_stack.DEFAULT_SLOT_RULES,
                      "customized": bool(name in customized_slots or pin),
                      "mode": "pin" if pin else "native" if rule.prefer_native else "adaptive",
                      "policy": policy, "lineage": lineage, "previous_stable": previous_stable,
                      "canary_model": canary_model, "canary_ratio": canary_ratio,
                      "allow_providers": allow_providers, "deny_providers": deny_providers,
                      "binding": binding,
                      "canary_status": {
                          "enabled": policy == "canary",
                          "canary_model": canary_model,
                          "canary_ratio": canary_ratio,
                          "previous_stable": previous_stable,
                      },
                      "model_id": pin, "resolved": active_stack.resolve_slot(name).to_dict(),
                      "candidates": [m.to_dict() for m in candidates],
                      "include_patterns": list(rule.include_patterns),
                      "pin_in_catalog": _pin_in_catalog(catalog_for_pins, rule.cli, pin),
                      "literal_lock": _literal_lock(rule.include_patterns)})
    deleted_builtins = [s for s in model_stack.DEFAULT_SLOT_RULES if s in stack.disabled_slots()]
    reviewer_options = ["", *rules]
    reviewer_options.extend(cli for cli, meta in metadata.items() if meta["enabled"] and cli not in rules)
    env_view = (os.environ.get(contracts.ENV_HFLOW_VIEW) or "").strip().lower()
    configured_view = cfg.get("default_view")
    sre_cfg = contracts.sre_webhook_config(cfg)
    return {
        "config_path": str(cfg_file), "executors": executors, "slots": slots,
        "deleted_builtin_slots": deleted_builtins,
        "tiers": {tier: list(names) for tier, names in stack.tiers().items()},
        "repo_rules": [p.to_dict() for p in repo_rules.load_rule_packs(rules_home, include_disabled=True)],
        "ui_verify": {
            **contracts.ui_verify_config(cfg),
            "reviewer_options": reviewer_options,
            "modes": list(contracts.UI_VERIFY_MODES),
            "review_modes": list(contracts.UI_VERIFY_REVIEW_MODES),
            "block_on_options": list(contracts.UI_VERIFY_BLOCK_ON),
        },
        "worker_view": {
            "default_view": contracts.default_worker_view(cfg),
            "configured": configured_view if isinstance(configured_view, str) else "",
            "options": list(contracts.WORKER_VIEW_MODES),
            "env_override": env_view if env_view in contracts.WORKER_VIEW_MODES else "",
        },
        "delivery": {
            **contracts.delivery_config(cfg),
            "autonomy_modes": list(contracts.DELIVERY_AUTONOMY_MODES),
            "targets": list(contracts.DELIVERY_TARGETS),
            "judge_slot_options": ["high", *reviewer_options[1:]],
        },
        "research": contracts.research_config(cfg),
        "sound": {
            **contracts.sound_config(cfg),
            "presets": list(contracts.SOUND_PRESETS),
            "trigger_options": list(contracts.SOUND_TRIGGERS),
        },
        "execution_profile": _execution_profile_state(cfg),
        "compute_pool": {
            **contracts.compute_pool_config(cfg),
            "modes": list(contracts.COMPUTE_POOL_MODES),
        },
        "sre_webhook": {
            **sre_cfg,
            "token_configured": bool(sre_bridge.resolve_sre_token(sre_cfg)),
        },
        "drifts": _detect_drifts(active_stack),
        "unregistered_models": _unregistered_models(active_stack),
        "adapt_events": _adapt_events(cfg_file),
        "zombie_disabled_models": [item for executor in executors for item in executor["zombie_disabled_models"]],
    }


def get_config_state(
    *,
    config_path: Path | None = None,
    rules_home: Path | None = None,
    refresh_catalog: bool = False,
) -> dict[str, Any]:
    """Read effective local settings without invoking discovery unless requested."""
    cfg_file = _config_file(config_path)
    return _state(cfg_file, _read_config(cfg_file), rules_home, refresh=refresh_catalog)


def _text(payload: Mapping[str, Any], key: str, *, empty: bool = False) -> str:
    raw = payload.get(key)
    if not isinstance(raw, str) or not raw.isprintable() and raw != "":
        raise ValueError(f"{key} must be a printable string")
    try:
        raw.encode("utf-8")
    except UnicodeError as exc:
        raise ValueError(f"{key} must be valid UTF-8") from exc
    value = raw.strip()
    if not (value or empty):
        raise ValueError(f"{key} cannot be empty")
    return value


def _id(payload: Mapping[str, Any], key: str) -> str:
    value = _text(payload, key).lower()
    if not _ID.fullmatch(value):
        raise ValueError(f"Invalid {key}: {value!r}")
    return model_stack.canonical_slot(value) if key == "slot" else model_stack._normalize_cli_name(value)


def _model_id(payload: Mapping[str, Any], key: str = "model_id", *, empty: bool = False) -> str:
    value = _text(payload, key, empty=empty)
    if value and (value.startswith("-") or not _MODEL_ID.fullmatch(value)):
        raise ValueError(f"Invalid {key}: {value!r}")
    return value


def _boolean(payload: Mapping[str, Any], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise ValueError(f"{key} must be true or false")
    return value


def _string_list(value: Any, key: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(x, str) or not x.isprintable() for x in value):
        raise ValueError(f"{key} must be a list of printable strings")
    return list(value)


def _provider_list(value: Any, key: str) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(f"{key} must be a list of printable strings")
    out: list[str] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str) or not item.isprintable():
            raise ValueError(f"{key} must be a list of printable strings")
        text = item.strip()
        if not text or text.startswith("-"):
            raise ValueError(f"Invalid {key}: {item!r}")
        marker = text.lower()
        if marker in seen:
            continue
        seen.add(marker)
        out.append(text)
    return out


def _canary_ratio(payload: Mapping[str, Any], key: str = "canary_ratio") -> float:
    raw = payload.get(key)
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"{key} must be a number between 0 and 1")
    number = float(raw)
    if number != number or not 0.0 <= number <= 1.0:
        raise ValueError(f"{key} must be a number between 0 and 1")
    return number


def _flatten_binding(payload: Mapping[str, Any]) -> dict[str, Any]:
    if "binding" not in payload:
        return dict(payload)
    nested = payload.get("binding")
    if not isinstance(nested, Mapping):
        raise ValueError("binding must be an object")
    merged = {key: nested[key] for key in _BINDING_KEYS if key in nested}
    merged.update({key: value for key, value in payload.items() if key != "binding"})
    return merged


def _sync_binding(entry: dict[str, Any], updates: Mapping[str, Any] | None = None) -> None:
    nested = entry.get("binding")
    binding = dict(nested) if isinstance(nested, Mapping) else {}
    if updates:
        for key, value in updates.items():
            entry[key] = value
            binding[key] = value
    for key in _BINDING_KEYS:
        if key in entry:
            binding[key] = entry[key]
        elif key in binding:
            entry[key] = binding[key]
    if binding:
        entry["binding"] = binding


def _apply_executor_providers(cfg: dict[str, Any], cli: str, updates: Mapping[str, list[str]]) -> None:
    if not updates:
        return
    ms = _section(cfg, "model_stack")
    slots = _section(ms, "slots")
    rules = model_stack.ModelStack(config=cfg).rules(include_disabled=True)
    names = {name for name, rule in rules.items() if model_stack._normalize_cli_name(rule.cli) == cli}
    for raw_name, override in list(slots.items()):
        if not isinstance(override, Mapping):
            continue
        name = model_stack.canonical_slot(str(raw_name))
        overlay_cli = override.get("cli")
        if name in names or (
            isinstance(overlay_cli, str) and model_stack._normalize_cli_name(overlay_cli) == cli
        ):
            names.add(name)
    for name in names:
        prior_keys = [key for key in slots if model_stack.canonical_slot(str(key)) == name]
        entry: dict[str, Any] = {}
        for key in prior_keys:
            prior_entry = slots.get(key)
            if isinstance(prior_entry, Mapping):
                entry.update(prior_entry)
            del slots[key]
        _sync_binding(entry, updates)
        slots[name] = entry


def _check_fields(payload: Mapping[str, Any], allowed: set[str]) -> None:
    if payload.keys() - allowed:
        raise ValueError("Unexpected mutation fields")


def _edit_executor(action: str, payload: Mapping[str, Any], cfg: dict[str, Any], catalog_file: Path) -> None:
    cli = _id(payload, "cli")
    executors = _section(cfg, "executors")
    metadata = model_stack.executor_metadata(cfg)
    meta = metadata.get(cli)
    if action == "upsert_executor":
        _check_fields(payload, {"cli", "allow_providers", "deny_providers"} | _BOOL_FIELDS | _ARG_FIELDS | _TEXT_FIELDS)
        entry = _section(executors, cli)
        provider_updates: dict[str, list[str]] = {}
        for key in payload.keys() - {"cli"}:
            if key in _BOOL_FIELDS:
                entry[key] = _boolean(payload, key)
            elif key in _ARG_FIELDS:
                value = payload[key]
                entry[key] = None if key == "headless_args" and value is None else _string_list(value, key)
            elif key in {"allow_providers", "deny_providers"}:
                providers = _provider_list(payload[key], key)
                entry[key] = providers
                provider_updates[key] = providers
            else:
                entry[key] = _text(payload, key, empty=key == "model_flag")
        _apply_executor_providers(cfg, cli, provider_updates)
        return
    if meta is None:
        raise ValueError(f"Unknown executor: {cli}")
    if action == "delete_executor":
        _check_fields(payload, {"cli"})
        if meta["builtin"]:
            raise ValueError("Built-in executors can be disabled but not deleted")
        slots = [name for name, rule in model_stack.ModelStack(config=cfg).rules().items() if rule.cli == cli]
        if slots:
            raise ValueError(f"Executor is still assigned to slots: {', '.join(slots)}")
        for key in list(executors):
            if model_stack._normalize_cli_name(key) == cli:
                del executors[key]
        return
    fields = {"cli", "model_id"}
    _check_fields(payload, fields | {"display_name", "family"} if action == "add_model"
                  else fields | {"enabled"} if action == "toggle_model" else fields)
    model_id = _model_id(payload)
    model_key = _model_key(model_id)
    entry = _section(executors, cli)
    custom = meta["custom_models"]
    disabled = meta["disabled_models"]
    if action == "add_model":
        item = {"model_id": model_id}
        for key in {"display_name", "family"} & payload.keys():
            item[key] = _text(payload, key, empty=True)
        previous = next((x for x in custom if _model_key(x) == model_key), None)
        if isinstance(previous, Mapping):
            item = {**previous, **item}
        entry["custom_models"] = [x for x in custom if _model_key(x) != model_key] + [item]
    elif action == "remove_model":
        if not any(_model_key(x) == model_key for x in custom):
            raise ValueError(f"Not a custom model: {model_id}")
        entry["custom_models"] = [x for x in custom if _model_key(x) != model_key]
        entry["disabled_models"] = [x for x in disabled if _model_key(x) != model_key]
    else:
        enabled = _boolean(payload, "enabled")
        if not any(_model_key(x) == model_key for x in custom + disabled):
            catalog = model_stack.load_catalog(path=catalog_file)
            if not catalog or not any(_model_key(m.model_id) == model_key for m in catalog.models_for(cli)):
                raise ValueError(f"Unknown model for {cli}: {model_id}")
        entry["disabled_models"] = [x for x in disabled if _model_key(x) != model_key] + ([] if enabled else [model_id])


def _pattern_list(value: Any) -> list[str]:
    items = _string_list(value, "include_patterns")
    out: list[str] = []
    for item in items:
        text = item.strip()
        if not text:
            continue
        if text.startswith("-") or not re.fullmatch(r"[\w./:@=,\[\]\-*?]{1,512}", text):
            raise ValueError(f"Invalid include_patterns: {item!r}")
        out.append(text)
    return out


def _restore_include_patterns(entry: dict[str, Any], name: str) -> None:
    if name in model_stack.DEFAULT_SLOT_RULES:
        entry.pop("include_patterns", None)
    else:
        entry["include_patterns"] = []


def _stale_literal_lock(patterns: Any, *anchors: str) -> bool:
    if isinstance(patterns, str):
        patterns = [patterns]
    if not isinstance(patterns, (list, tuple)):
        return False
    items = [str(item).strip() for item in patterns if str(item).strip()]
    if not items or any("*" in item or "?" in item for item in items):
        return False
    locked = {value.strip().lower() for value in anchors if isinstance(value, str) and value.strip()}
    return bool(locked) and all(item.lower() in locked for item in items)


def _sync_existing_slot_tiers(
    cfg: dict[str, Any],
    ms: Mapping[str, Any],
    *,
    prev_pool_slots: set[str] | frozenset[str] = frozenset(),
) -> None:
    """Persist explicit execution tiers and clear stale synced tiers on pool removal."""
    raw_slots = ms.get("slots")
    if not isinstance(raw_slots, dict):
        return
    stack = model_stack.ModelStack(config=cfg)
    configured = stack.configured_tiers(include_disabled=True)
    in_configured = {
        name for tier_name in ("high", "mid", "low")
        for name in configured.get(tier_name, ())
    }
    for key, entry in raw_slots.items():
        if not isinstance(entry, dict):
            continue
        canon = model_stack.canonical_slot(str(key))
        current_tier = str(entry.get("tier") or "").strip().lower()
        if canon in in_configured:
            entry["tier"] = stack.effective_slot_tier(canon)
        elif current_tier in configured and canon not in configured[current_tier]:
            eff = stack.effective_slot_tier(canon)
            if eff != current_tier:
                entry["tier"] = eff
            elif canon in prev_pool_slots:
                default_rule = model_stack.DEFAULT_SLOT_RULES.get(canon)
                if default_rule is not None:
                    entry["tier"] = default_rule.tier
                else:
                    entry.pop("tier", None)
        elif canon in prev_pool_slots:
            default_rule = model_stack.DEFAULT_SLOT_RULES.get(canon)
            if default_rule is not None:
                entry["tier"] = default_rule.tier
            else:
                entry.pop("tier", None)


def _optional_register_text(payload: Mapping[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise ValueError(f"{key} must be a string")
    return value


def _register_model_slot(payload: Mapping[str, Any], cfg: dict[str, Any], catalog_file: Path) -> None:
    _check_fields(payload, _REGISTER_MODEL_SLOT_FIELDS)
    cli = payload.get("cli")
    model_id = payload.get("model_id")
    if not isinstance(cli, str) or not cli.strip():
        raise ValueError("cli must be a non-empty string")
    if not isinstance(model_id, str) or not model_id.strip():
        raise ValueError("model_id must be a non-empty string")
    kwargs: dict[str, Any] = {}
    for key in ("slot", "tier", "policy", "tier_position"):
        if key in payload:
            kwargs[key] = _optional_register_text(payload, key)
    for key in ("add_to_tier", "overwrite", "force"):
        if key in payload:
            kwargs[key] = _boolean(payload, key)
    for key in ("extra_tiers", "include_patterns"):
        if key in payload:
            kwargs[key] = _string_list(payload[key], key)
    try:
        model_stack.register_model_slot_into_config(
            cfg, cli.strip(), model_id.strip(), catalog_file=catalog_file, **kwargs,
        )
    except TypeError as exc:
        raise ValueError(str(exc)) from exc


def _edit_slots(
    action: str,
    payload: Mapping[str, Any],
    cfg: dict[str, Any],
    catalog_file: Path | None = None,
) -> None:
    if action == "register_model_slot":
        if catalog_file is None:
            raise ValueError("catalog_file is required to register a model slot")
        _register_model_slot(payload, cfg, catalog_file)
        return
    stack = model_stack.ModelStack(config=cfg)
    rules = stack.rules()
    ms = _section(cfg, "model_stack")
    if action == "set_tiers":
        _check_fields(payload, {"tiers"})
        choices = payload.get("tiers")
        if not isinstance(choices, Mapping) or not choices:
            raise ValueError("tiers must be a non-empty object")
        _check_fields(choices, set(model_stack.INTENT_TIERS))
        prev_configured = stack.configured_tiers(include_disabled=True)
        prev_pool_slots = {
            name for tier_name in ("high", "mid", "low")
            for name in prev_configured.get(tier_name, ())
        }
        target = _section(ms, "tiers")
        for tier, names in choices.items():
            chosen = [_id({"slot": s}, "slot") for s in _string_list(names, tier)]
            if any(s not in rules for s in chosen) or len(set(chosen)) != len(chosen):
                raise ValueError(f"{tier} contains unknown or duplicate slots")
            for existing in list(target):
                if existing != tier and existing.strip().lower() == tier:
                    del target[existing]
            target[tier] = chosen
        _sync_existing_slot_tiers(cfg, ms, prev_pool_slots=prev_pool_slots)
        return
    name = _id(payload, "slot")
    slots, pins = _section(ms, "slots"), _section(ms, "pins")
    raw_disabled = ms.get("disabled_slots", [])
    if not isinstance(raw_disabled, list):
        raise ValueError("disabled_slots must be a list")
    disabled = [model_stack.canonical_slot(str(s)) for s in raw_disabled if isinstance(s, str) and s.strip()]
    prior_keys = [key for key in slots if model_stack.canonical_slot(key) == name]
    pin_keys = [key for key in pins if model_stack.canonical_slot(key) == name]
    if action == "delete_slot":
        _check_fields(payload, {"slot"})
        if name not in rules:
            raise ValueError(f"Unknown slot: {name}")
        for key in prior_keys:
            del slots[key]
        for key in pin_keys:
            del pins[key]
        raw_tiers = ms.get("tiers")
        if isinstance(raw_tiers, dict):
            for tier, pool in list(raw_tiers.items()):
                if isinstance(pool, list):
                    raw_tiers[tier] = [s for s in pool if model_stack.canonical_slot(str(s)) != name]
        if name in model_stack.DEFAULT_SLOT_RULES and name not in disabled:
            disabled.append(name)
            ms["disabled_slots"] = disabled
        return
    if action == "restore_slot":
        _check_fields(payload, {"slot"})
        if name not in model_stack.DEFAULT_SLOT_RULES:
            raise ValueError(f"Not a built-in slot: {name}")
        ms["disabled_slots"] = [s for s in disabled if s != name]
        if not ms["disabled_slots"]:
            ms.pop("disabled_slots", None)
        return
    if action == "reset_slot":
        _check_fields(payload, {"slot"})
        if name not in model_stack.DEFAULT_SLOT_RULES or name not in rules:
            raise ValueError(f"Unknown built-in slot: {name}")
        for key in prior_keys:
            del slots[key]
        for key in pin_keys:
            del pins[key]
        return
    _check_fields(payload, {
        "slot", "cli", "tier", "mode", "model_id", "fallback_model",
        "include_patterns", "clear_include_patterns", "policy", "lineage",
        "previous_stable", "canary_model", "canary_ratio", "allow_providers",
        "deny_providers", "binding",
    })
    payload = _flatten_binding(payload)
    if name in disabled:
        ms["disabled_slots"] = [s for s in disabled if s != name]
        if not ms["disabled_slots"]:
            ms.pop("disabled_slots", None)
    prior = rules.get(name) or model_stack.DEFAULT_SLOT_RULES.get(name)
    cli = _id(payload, "cli") if "cli" in payload else (prior.cli if prior else "")
    meta = model_stack.executor_metadata(cfg).get(cli)
    if meta is None:
        raise ValueError(f"Unknown executor: {cli}")
    tier = _text(payload, "tier") if "tier" in payload else (prior.tier if prior else "mid")
    if tier not in model_stack.INTENT_TIERS:
        raise ValueError(f"Unknown tier: {tier}")
    old_pin = ""
    for key in pin_keys:
        value = pins.get(key)
        if isinstance(value, str) and value.strip():
            old_pin = value.strip()
            break
    old_fallback = ""
    if prior is not None and prior.fallback_model:
        old_fallback = prior.fallback_model
    entry: dict[str, Any] = {}
    for key in prior_keys:
        prior_entry = _object(slots, key)
        if not old_fallback:
            raw_fallback = prior_entry.get("fallback_model")
            if isinstance(raw_fallback, str) and raw_fallback.strip():
                old_fallback = raw_fallback.strip()
        entry.update(prior_entry)
        del slots[key]
    entry.update(cli=cli, tier=tier)
    if prior is None or cli != prior.cli:
        entry.update(family=meta["default_family"], quota_bucket=meta["quota_bucket"],
                     readonly_capable=meta["supports_readonly"])
    if "fallback_model" in payload:
        entry["fallback_model"] = _model_id(payload, "fallback_model", empty=True)
    mode = ""
    binding_updates: dict[str, Any] = {}
    if "mode" in payload or "model_id" in payload or "policy" in payload:
        if "mode" in payload:
            mode = _text(payload, "mode")
        elif "policy" in payload:
            mode = _text(payload, "policy")
        else:
            mode = "pin"
        if mode not in _SLOT_MODES:
            raise ValueError(f"Unknown slot mode: {mode}")
        entry["prefer_native"] = mode == "native"
        for key in pin_keys:
            del pins[key]
        if mode == "pin":
            pin = _model_id(payload)
            if cli == "cursor-agent" and model_stack.is_banned_cursor_model(pin):
                raise ValueError(f"Cursor model is blocked by policy: {pin}")
            if _model_key(pin) in {_model_key(x) for x in meta["disabled_models"]}:
                raise ValueError(f"Cannot pin a disabled model: {pin}")
            pins[name] = pin
            binding_updates["policy"] = "pin"
        elif mode == "native":
            if "model_id" in payload and _model_id(payload, empty=True):
                raise ValueError("model_id is only accepted in pin mode")
            binding_updates["policy"] = "native"
        elif mode == "canary":
            canary = ""
            if "canary_model" in payload:
                canary = _model_id(payload, "canary_model", empty=True)
            elif "model_id" in payload:
                canary = _model_id(payload, empty=True)
            if canary:
                binding_updates["canary_model"] = canary
            binding_updates["policy"] = "canary"
        elif mode in {"track_latest", "track_family"}:
            if "model_id" in payload and _model_id(payload, empty=True):
                raise ValueError("model_id is only accepted in pin mode")
            binding_updates["policy"] = mode
        else:
            if "model_id" in payload and _model_id(payload, empty=True):
                raise ValueError("model_id is only accepted in pin mode")
            if mode == "adaptive":
                binding_updates["policy"] = ""
    if "policy" in payload and "policy" not in binding_updates:
        policy = _text(payload, "policy", empty=True).lower()
        if policy and policy not in _SLOT_POLICIES:
            raise ValueError(f"Unknown slot policy: {policy}")
        binding_updates["policy"] = policy
    if "lineage" in payload:
        binding_updates["lineage"] = _text(payload, "lineage", empty=True)
    if "previous_stable" in payload:
        binding_updates["previous_stable"] = _model_id(payload, "previous_stable", empty=True)
    if "canary_model" in payload and "canary_model" not in binding_updates:
        binding_updates["canary_model"] = _model_id(payload, "canary_model", empty=True)
    if "canary_ratio" in payload:
        binding_updates["canary_ratio"] = _canary_ratio(payload)
    if "allow_providers" in payload:
        binding_updates["allow_providers"] = _provider_list(payload.get("allow_providers"), "allow_providers")
    if "deny_providers" in payload:
        binding_updates["deny_providers"] = _provider_list(payload.get("deny_providers"), "deny_providers")
    if binding_updates:
        _sync_binding(entry, binding_updates)
    else:
        _sync_binding(entry)
    explicit_patterns = "include_patterns" in payload
    explicit_clear = "clear_include_patterns" in payload
    if explicit_patterns and explicit_clear:
        raise ValueError("include_patterns and clear_include_patterns cannot be combined")
    if explicit_clear:
        if not isinstance(payload.get("clear_include_patterns"), bool):
            raise ValueError("clear_include_patterns must be true or false")
        if payload["clear_include_patterns"]:
            _restore_include_patterns(entry, name)
    elif explicit_patterns:
        entry["include_patterns"] = _pattern_list(payload.get("include_patterns"))
    elif mode in {"adaptive", "track_latest", "track_family", "canary"}:
        resolved_id = ""
        try:
            resolved_id = str(stack.resolve_slot(name).model_id or "")
        except Exception:
            resolved_id = ""
        if _stale_literal_lock(entry.get("include_patterns"), old_pin, old_fallback, resolved_id):
            _restore_include_patterns(entry, name)
    slots[name] = entry


def _edit_ui_verify(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action == "reset_ui_verify":
        _check_fields(payload, set())
        cfg.pop("ui_verify", None)
        return

    _check_fields(payload, {
        "mode", "reviewer", "review_mode", "max_duration_secs", "block_on",
        "dual_review", "cleanup_raw_capture",
    })
    changes: dict[str, Any] = {}
    for key, options in (
        ("mode", contracts.UI_VERIFY_MODES),
        ("review_mode", contracts.UI_VERIFY_REVIEW_MODES),
        ("block_on", contracts.UI_VERIFY_BLOCK_ON),
    ):
        if key in payload:
            value = _text(payload, key)
            if value not in options:
                raise ValueError(f"Invalid {key}: {value!r}")
            changes[key] = value
    if "max_duration_secs" in payload:
        duration = payload["max_duration_secs"]
        if not isinstance(duration, int) or isinstance(duration, bool) or not 5 <= duration <= 300:
            raise ValueError("max_duration_secs must be an integer between 5 and 300")
        changes["max_duration_secs"] = duration
    if "reviewer" in payload:
        reviewer = _text(payload, "reviewer", empty=True)
        if reviewer:
            rules = model_stack.ModelStack(config=cfg).rules()
            enabled = {cli for cli, meta in model_stack.executor_metadata(cfg).items() if meta["enabled"]}
            if reviewer not in rules and reviewer not in enabled:
                cli, separator, model = reviewer.partition(":")
                if not separator or cli not in enabled:
                    raise ValueError(f"Unknown reviewer: {reviewer}")
                model = _model_id({"reviewer": model}, "reviewer")
                reviewer = f"{cli}:{model}"
        changes["reviewer"] = reviewer
    for key in ("dual_review", "cleanup_raw_capture"):
        if key in payload:
            changes[key] = contracts.parse_strict_bool(payload[key], field_name=key)
    existing = cfg.get("ui_verify")
    cfg["ui_verify"] = {**(existing if isinstance(existing, dict) else {}), **changes}


def _edit_worker_view(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action == "reset_worker_view":
        _check_fields(payload, set())
        cfg.pop("default_view", None)
        cfg.pop("worker_view", None)
        return
    _check_fields(payload, {"default_view"})
    value = _text(payload, "default_view").lower()
    if value not in contracts.WORKER_VIEW_MODES:
        raise ValueError(f"Invalid default_view: {value!r}")
    cfg["default_view"] = value
    cfg.pop("worker_view", None)


def _sound_custom_file(payload: Mapping[str, Any]) -> str:
    raw = payload.get("custom_file")
    if not isinstance(raw, str):
        raise ValueError("custom_file must be a string")
    if "\n" in raw or "\r" in raw or "\x00" in raw:
        raise ValueError("custom_file contains invalid characters")
    value = raw.strip()
    if len(value) > 1024:
        raise ValueError("custom_file is too long")
    return value


def _edit_sound(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action == "reset_sound":
        _check_fields(payload, set())
        cfg.pop("sound", None)
        return
    _check_fields(payload, {"enabled", "sound", "custom_file", "on_failure", "triggers"})
    if not payload:
        raise ValueError("set_sound requires at least one field")
    changes: dict[str, Any] = {}
    if "enabled" in payload:
        changes["enabled"] = _boolean(payload, "enabled")
    if "on_failure" in payload:
        changes["on_failure"] = _boolean(payload, "on_failure")
    if "sound" in payload:
        raw_sound = payload["sound"]
        if not isinstance(raw_sound, str):
            raise ValueError("sound must be a string")
        value = raw_sound.strip().lower()
        if value not in contracts.SOUND_PRESETS:
            raise ValueError(f"Invalid sound: {value!r}")
        changes["sound"] = value
    if "custom_file" in payload:
        changes["custom_file"] = _sound_custom_file(payload)
    if "triggers" in payload:
        raw_triggers = payload["triggers"]
        if not isinstance(raw_triggers, list):
            raise ValueError("triggers must be a list of trigger names")
        cleaned: list[str] = []
        for item in raw_triggers:
            if not isinstance(item, str):
                raise ValueError("triggers entries must be strings")
            name = item.strip().lower()
            if name not in contracts.SOUND_TRIGGERS:
                raise ValueError(f"Invalid sound trigger: {item!r}")
            if name not in cleaned:
                cleaned.append(name)
        changes["triggers"] = cleaned
    existing = cfg.get("sound")
    cfg["sound"] = {**(existing if isinstance(existing, dict) else {}), **changes}


def _judge_slot_options(cfg: dict[str, Any]) -> list[str]:
    metadata = model_stack.executor_metadata(cfg)
    rules = model_stack.ModelStack(config=cfg).rules()
    reviewer_options = ["", *rules]
    reviewer_options.extend(cli for cli, meta in metadata.items() if meta["enabled"] and cli not in rules)
    return ["high", *reviewer_options[1:]]


def _edit_delivery(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action == "reset_delivery":
        _check_fields(payload, set())
        cfg.pop("delivery", None)
        return
    _check_fields(payload, {
        "autonomy", "default_target", "judge_slot", "dual_for_high_risk",
        "min_confidence", "max_fix_rounds", "ci_timeout_secs", "judge_timeout_secs",
        "notify_inbox", "notify_on_delivered",
    })
    if not payload:
        raise ValueError("set_delivery requires at least one field")
    changes: dict[str, Any] = {}
    if "autonomy" in payload:
        value = _text(payload, "autonomy").lower()
        if value not in contracts.DELIVERY_AUTONOMY_MODES:
            raise ValueError(f"Invalid autonomy: {value!r}")
        changes["autonomy"] = value
    if "default_target" in payload:
        value = _text(payload, "default_target").lower()
        if value not in contracts.DELIVERY_TARGETS:
            raise ValueError(f"Invalid default_target: {value!r}")
        changes["default_target"] = value
    if "judge_slot" in payload:
        value = _text(payload, "judge_slot")
        options = _judge_slot_options(cfg)
        if value not in options and value.lower() in options:
            value = value.lower()
        if value not in options:
            raise ValueError(f"Invalid judge_slot: {value!r}")
        changes["judge_slot"] = value
    if "min_confidence" in payload:
        raw = payload["min_confidence"]
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError("min_confidence must be a number between 0 and 1")
        number = float(raw)
        if number != number or not 0.0 <= number <= 1.0:
            raise ValueError("min_confidence must be a number between 0 and 1")
        changes["min_confidence"] = number
    if "max_fix_rounds" in payload:
        raw = payload["max_fix_rounds"]
        if isinstance(raw, bool) or not isinstance(raw, int) or not 0 <= raw <= 10:
            raise ValueError("max_fix_rounds must be an integer between 0 and 10")
        changes["max_fix_rounds"] = raw
    if "ci_timeout_secs" in payload:
        raw = payload["ci_timeout_secs"]
        if isinstance(raw, bool) or not isinstance(raw, int) or not 30 <= raw <= 7200:
            raise ValueError("ci_timeout_secs must be an integer between 30 and 7200")
        changes["ci_timeout_secs"] = raw
    if "judge_timeout_secs" in payload:
        raw = payload["judge_timeout_secs"]
        if isinstance(raw, bool) or not isinstance(raw, int) or not 30 <= raw <= 1800:
            raise ValueError("judge_timeout_secs must be an integer between 30 and 1800")
        changes["judge_timeout_secs"] = raw
    for key in ("dual_for_high_risk", "notify_inbox", "notify_on_delivered"):
        if key in payload:
            changes[key] = contracts.parse_strict_bool(payload[key], field_name=key)
    existing = cfg.get("delivery")
    cfg["delivery"] = {**(existing if isinstance(existing, dict) else {}), **changes}


def _edit_research(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action == "reset_research":
        _check_fields(payload, set())
        cfg.pop("research", None)
        return

    bool_fields = ("inject_directive", "inject_context", "auto_index_on_closeout", "preserve_race_losers")
    context_limits = {"max_context_topics": 50, "max_context_chars": 8000}
    _check_fields(payload, {"default_dir", "privacy_check", *bool_fields, *context_limits})
    if not payload:
        raise ValueError("set_research requires at least one field")

    changes: dict[str, Any] = {}
    if "default_dir" in payload:
        directory = contracts.normalize_research_root_dir(_text(payload, "default_dir"))
        if not directory:
            raise ValueError("default_dir must be a safe repository-relative research directory")
        changes["default_dir"] = directory
    for key in bool_fields:
        if key in payload:
            value = payload[key]
            if not isinstance(value, bool):
                raise ValueError(f"{key} must be true or false")
            changes[key] = value
    for key, limit in context_limits.items():
        if key in payload:
            value = payload[key]
            if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= limit:
                raise ValueError(f"{key} must be an integer between 0 and {limit}")
            changes[key] = value
    if "privacy_check" in payload:
        mode = _text(payload, "privacy_check").lower()
        if mode not in contracts.RESEARCH_PRIVACY_MODES:
            raise ValueError("privacy_check must be block, warn, or off")
        changes["privacy_check"] = mode

    existing = cfg.get("research")
    cfg["research"] = {**(existing if isinstance(existing, dict) else {}), **changes}


def _stored_execution_profile_name(cfg: Mapping[str, Any]) -> str:
    raw = cfg.get("execution_profile", cfg.get("profile", contracts.DEFAULT_EXECUTION_PROFILE))
    if isinstance(raw, dict):
        raw = raw.get("profile", raw.get("mode", contracts.DEFAULT_EXECUTION_PROFILE))
    text = str(raw or contracts.DEFAULT_EXECUTION_PROFILE).strip().lower()
    if text not in contracts.EXECUTION_PROFILES:
        return contracts.DEFAULT_EXECUTION_PROFILE
    return text


def _without_profile_locks(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    return {key: item for key, item in value.items() if key not in _PROFILE_LOCK_KEYS}


def _edit_execution_profile(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action == "reset_execution_profile":
        _check_fields(payload, set())
        cfg.pop("execution_profile", None)
        cfg.pop("profile", None)
        cfg.pop("turbo", None)
        return
    _check_fields(payload, set(_EXECUTION_PROFILE_FIELDS))
    if not payload:
        raise ValueError("set_execution_profile requires at least one field")
    changes: dict[str, Any] = {}
    if "profile" in payload:
        value = _text(payload, "profile").lower()
        if value not in contracts.EXECUTION_PROFILES:
            raise ValueError(f"Invalid profile: {value!r}")
        changes["profile"] = value
    if "speculative_repair_mode" in payload:
        value = _text(payload, "speculative_repair_mode").lower()
        if value not in contracts.SPECULATIVE_REPAIR_MODES:
            raise ValueError(f"Invalid speculative_repair_mode: {value!r}")
        changes["speculative_repair_mode"] = value
    for key, (low, high) in _EXECUTION_PROFILE_INTS.items():
        if key not in payload:
            continue
        raw = payload[key]
        if isinstance(raw, bool) or not isinstance(raw, int) or not low <= raw <= high:
            raise ValueError(f"{key} must be an integer between {low} and {high}")
        changes[key] = raw
    for key, (low, high) in _EXECUTION_PROFILE_FLOATS.items():
        if key not in payload:
            continue
        raw = payload[key]
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError(f"{key} must be a number between {low} and {high}")
        try:
            number = float(raw)
        except OverflowError as exc:
            raise ValueError(f"{key} must be a number between {low} and {high}") from exc
        if not math.isfinite(number) or not low <= number <= high:
            raise ValueError(f"{key} must be a number between {low} and {high}")
        changes[key] = number
    for key in ("speculative_repair", "parallel_qa", "parallel_worktree_prep"):
        if key in payload:
            changes[key] = contracts.parse_strict_bool(payload[key], field_name=key)
    execution_profile = _without_profile_locks(cfg.get("execution_profile"))
    execution_profile.pop("mode", None)
    execution_profile["profile"] = changes.get("profile", _stored_execution_profile_name(cfg))
    turbo = _without_profile_locks(cfg.get("turbo"))
    for key, value in changes.items():
        if key == "profile":
            continue
        execution_profile[key] = value
        turbo[key] = value
    cfg["execution_profile"] = execution_profile
    cfg["turbo"] = turbo
    cfg.pop("profile", None)


def _compute_host_list(value: Any, key: str) -> list[str]:
    if isinstance(value, str):
        items = [part.strip() for part in value.split(",") if part.strip()]
    elif isinstance(value, list):
        items = []
        for item in value:
            if not isinstance(item, str) or not item.isprintable():
                raise ValueError(f"{key} must be a list of printable host patterns")
            text = item.strip()
            if text:
                items.append(text)
    else:
        raise ValueError(f"{key} must be a list of host patterns")
    out: list[str] = []
    for item in items:
        if not _COMPUTE_HOST.fullmatch(item):
            raise ValueError(f"Invalid {key}: {item!r}")
        if item not in out:
            out.append(item)
    return out


def _compute_endpoint(value: Any, key: str, *, allow_empty: bool) -> str:
    if not isinstance(value, str) or (value and not value.isprintable()):
        raise ValueError(f"{key} must be a printable string")
    text = value.strip()
    if not text:
        if allow_empty:
            return ""
        raise ValueError(f"{key} cannot be empty")
    lowered = text.lower()
    if lowered in {"auto", "local"}:
        return lowered
    if not _COMPUTE_HOST.fullmatch(text):
        raise ValueError(f"Invalid {key}: {text!r}")
    return text


def _compute_max_slots(value: Any) -> dict[str, int]:
    if isinstance(value, str):
        mapping: dict[str, Any] = {}
        for part in (piece.strip() for piece in value.split(",")):
            if not part:
                continue
            host, separator, raw = part.partition("=")
            if not separator:
                raise ValueError("max_slots must be host=N pairs")
            try:
                mapping[host.strip()] = int(raw.strip())
            except ValueError as exc:
                raise ValueError("max_slots values must be integers") from exc
        value = mapping
    if not isinstance(value, dict):
        raise ValueError("max_slots must be an object of host=N")
    slots: dict[str, int] = {}
    for raw_host, raw_slots in value.items():
        if not isinstance(raw_host, str) or not _COMPUTE_HOST.fullmatch(raw_host.strip()):
            raise ValueError(f"Invalid max_slots host: {raw_host!r}")
        if isinstance(raw_slots, bool) or not isinstance(raw_slots, int):
            raise ValueError("max_slots values must be integers")
        if not 1 <= raw_slots <= contracts.MAX_CONCURRENT_JOBS:
            raise ValueError(f"max_slots must be an integer between 1 and {contracts.MAX_CONCURRENT_JOBS}")
        slots[raw_host.strip()] = raw_slots
    return slots


def _edit_compute_pool(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action != "set_compute_pool":
        raise ValueError(f"Unknown config action: {action}")
    _check_fields(payload, set(_COMPUTE_POOL_FIELDS))
    if not payload:
        raise ValueError("set_compute_pool requires at least one field")
    changes: dict[str, Any] = {}
    if "enabled" in payload:
        changes["enabled"] = contracts.parse_strict_bool(payload["enabled"], field_name="enabled")
    if "mode" in payload:
        mode = _text(payload, "mode").lower()
        if mode not in contracts.COMPUTE_POOL_MODES:
            raise ValueError(f"Invalid mode: {mode!r}")
        changes["mode"] = mode
    if "hosts" in payload:
        changes["hosts"] = _compute_host_list(payload.get("hosts"), "hosts")
    if "exclude_hosts" in payload:
        changes["exclude_hosts"] = _compute_host_list(payload.get("exclude_hosts"), "exclude_hosts")
    if "max_slots" in payload:
        changes["max_slots"] = _compute_max_slots(payload.get("max_slots"))
    if "ui_host" in payload:
        changes["ui_host"] = _compute_endpoint(payload.get("ui_host"), "ui_host", allow_empty=False)
    if "verify_host" in payload:
        changes["verify_host"] = _compute_endpoint(payload.get("verify_host"), "verify_host", allow_empty=True)
    for key in ("shard_verify", "verify_cache_enabled", "fallback_local"):
        if key in payload:
            changes[key] = contracts.parse_strict_bool(payload[key], field_name=key)
    enabled = changes.get("enabled")
    mode = changes.get("mode")
    if "enabled" in changes and "mode" in changes:
        if enabled and mode == "off":
            raise ValueError("enabled true cannot be combined with mode off")
        if not enabled and mode in {"auto", "remote"}:
            raise ValueError("enabled false cannot be combined with mode auto or remote")
    existing = cfg.get("compute_pool")
    stored = dict(existing) if isinstance(existing, dict) else {}
    if "enabled" in changes and "mode" not in changes:
        if enabled:
            current = str(stored.get("mode") or "").strip().lower()
            if current not in {"auto", "remote"}:
                changes["mode"] = "auto"
        else:
            changes["mode"] = "off"
    elif "mode" in changes and "enabled" not in changes:
        changes["enabled"] = mode != "off"
    # A disabled pool must not keep dispatching ordinary verification to a stale host.
    if changes.get("enabled") is False and "verify_host" not in changes:
        changes["verify_host"] = ""
    cfg["compute_pool"] = {**stored, **changes}


def _without_sre_secrets(value: Mapping[str, Any]) -> dict[str, Any]:
    return {key: item for key, item in value.items() if str(key).strip().lower() not in _SRE_SECRET_KEYS}


def _sre_token_file(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("token_file must be a string")
    if "\n" in value or "\r" in value or "\x00" in value:
        raise ValueError("token_file must not contain newlines or NUL")
    return value.strip()


def _cut_untrusted(text: str, needle: str) -> str:
    """Remove a submitted secret without eating a longer public word such as userinfo."""
    if len(needle) < 4 or needle not in text:
        return text
    if any(mark in needle for mark in ("://", "/", "?", "=", "@")):
        return text.replace(needle, "")
    return re.sub(rf"(?<![A-Za-z0-9_]){re.escape(needle)}(?![A-Za-z0-9_])", "", text)


def _secret_needles(raw: str, *, always_include: bool = False) -> list[str]:
    """Collect a submitted string's URL, userinfo, and query secrets for redaction."""
    needles: list[str] = []
    variants = [raw]
    stripped = raw.strip()
    if stripped and stripped != raw:
        variants.append(stripped)
    urls: list[str] = []
    for variant in variants:
        urls.extend(_URL_TEXT_RE.findall(variant))
        if always_include or "://" in variant:
            urls.append(variant)
    seen: set[str] = set()
    for url in urls:
        if not url or url in seen:
            continue
        seen.add(url)
        needles.append(url)
        try:
            parsed = urlsplit(url.strip())
        except ValueError:
            continue
        netloc = parsed.netloc
        if "@" in netloc:
            userinfo = netloc.rsplit("@", 1)[0]
            if userinfo:
                needles.append(userinfo)
        for part in (parsed.username, parsed.password):
            if part:
                needles.append(part)
        if parsed.query:
            needles.append(parsed.query)
            for segment in parsed.query.split(";"):
                for _key, value in parse_qsl(segment, keep_blank_values=True):
                    if value:
                        needles.append(value)
    return needles


def _redact_config_error(message: str, raw_url: Any = None, *, extra_values: Any = ()) -> str:
    """Drop submitted webhook URLs and query credentials from a public error string."""
    text = str(message or "")
    needles: list[str] = []
    if isinstance(raw_url, str) and raw_url:
        needles.extend(_secret_needles(raw_url, always_include=True))
    for value in extra_values or ():
        if isinstance(value, str) and value:
            needles.extend(_secret_needles(value))
    for needle in sorted(set(needles), key=len, reverse=True):
        text = _cut_untrusted(text, needle)
    text = _URL_TEXT_RE.sub("", text)
    text = _QUERY_SECRET_RE.sub(lambda match: match.group(1), text)
    collapsed = " ".join(text.split())
    return collapsed or "Invalid configuration"


def _sre_enabled_without_usable_url(
    changes: Mapping[str, Any],
    stored: Mapping[str, Any],
    candidate_cfg: Mapping[str, Any],
) -> bool:
    """Reject enable when the direct URL is missing or invalid and no env URL resolves."""
    if "url" in changes:
        direct = changes.get("url")
    else:
        direct = stored.get("url")
    direct_text = direct.strip() if isinstance(direct, str) else ""
    direct_valid = False
    if direct_text:
        try:
            direct_valid = bool(contracts.validate_sre_webhook_url(direct_text))
        except ValueError:
            direct_valid = False
    try:
        resolved_raw = contracts.sre_webhook_config(dict(candidate_cfg)).get("url")
    except (TypeError, ValueError):
        resolved_raw = ""
    resolved = resolved_raw.strip() if isinstance(resolved_raw, str) else ""
    return not direct_valid and not resolved


def _sre_node_map(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ValueError("node_map must be an object of strings")
    mapped: dict[str, str] = {}
    for raw_key, raw_value in value.items():
        if not isinstance(raw_key, str) or not isinstance(raw_value, str):
            raise ValueError("node_map keys and values must be strings")
        try:
            key = contracts.validate_sre_node_key(raw_key)
            target = contracts.validate_sre_node_target(raw_value)
        except ValueError:
            raise ValueError("Invalid node_map entry") from None
        mapped[key] = target
    return mapped


def _edit_sre_webhook(action: str, payload: Mapping[str, Any], cfg: dict[str, Any]) -> None:
    if action == "reset_sre_webhook":
        _check_fields(payload, set())
        cfg.pop("sre_webhook", None)
        return
    if action != "set_sre_webhook":
        raise ValueError(f"Unknown config action: {action}")
    _check_fields(payload, set(_SRE_WEBHOOK_FIELDS))
    if not payload:
        raise ValueError("set_sre_webhook requires at least one field")
    stored: Mapping[str, Any] = {}
    try:
        changes: dict[str, Any] = {}
        if "enabled" in payload:
            changes["enabled"] = contracts.parse_strict_bool(payload["enabled"], field_name="enabled")
        if "url" in payload:
            changes["url"] = contracts.validate_sre_webhook_url(payload.get("url"), allow_empty=True)
        if "token_env" in payload:
            changes["token_env"] = contracts.validate_sre_token_env(payload.get("token_env"))
        if "token_file" in payload:
            changes["token_file"] = _sre_token_file(payload.get("token_file"))
        if "timeout_secs" in payload:
            timeout = payload.get("timeout_secs")
            if isinstance(timeout, bool) or not isinstance(timeout, int) or not 1 <= timeout <= 30:
                raise ValueError("timeout_secs must be an integer between 1 and 30")
            changes["timeout_secs"] = timeout
        if "node_map" in payload:
            changes["node_map"] = _sre_node_map(payload.get("node_map"))
        if "notify_on_doctor" in payload:
            changes["notify_on_doctor"] = contracts.parse_strict_bool(
                payload.get("notify_on_doctor"), field_name="notify_on_doctor",
            )
        existing = cfg.get("sre_webhook")
        stored = _without_sre_secrets(existing) if isinstance(existing, dict) else {}
        merged = {**stored, **changes}
        stored_url = stored.get("url")
        if (
            merged.get("enabled") is True
            and "url" not in changes
            and isinstance(stored_url, str)
            and stored_url != ""
        ):
            try:
                contracts.validate_sre_webhook_url(stored_url)
            except ValueError:
                raise ValueError("SRE webhook enabled requires a valid non-empty url") from None
        if merged.get("enabled") is True and _sre_enabled_without_usable_url(
            changes, stored, {**cfg, "sre_webhook": merged},
        ):
            raise ValueError("SRE webhook enabled requires a non-empty url")
    except ValueError as exc:
        extra_values = [value for value in payload.values() if isinstance(value, str)]
        stored_url = stored.get("url")
        if isinstance(stored_url, str) and stored_url:
            extra_values.append(stored_url)
        raise ValueError(_redact_config_error(
            str(exc), payload.get("url"), extra_values=extra_values,
        )) from None
    cfg["sre_webhook"] = merged


def apply_config_mutation(
    action: str,
    payload: Mapping[str, Any],
    *,
    config_path: Path | None = None,
    rules_home: Path | None = None,
) -> dict[str, Any]:
    """Apply a validated edit atomically and return the updated editor state."""
    if not isinstance(payload, Mapping) or not isinstance(action, str):
        raise ValueError("Expected an action string and a payload object")
    cfg_file = _config_file(config_path)
    with _EDIT_LOCK:
        cfg = _read_config(cfg_file)
        if action == "refresh_catalog":
            _check_fields(payload, set())
            state = _state(cfg_file, cfg, rules_home, refresh=True)
        elif action == "test_sound":
            _check_fields(payload, {"sound", "custom_file"})
            play_kwargs: dict[str, Any] = {"config": cfg}
            if "sound" in payload:
                raw_sound = payload["sound"]
                if not isinstance(raw_sound, str):
                    raise ValueError("sound must be a string")
                sound_name = raw_sound.strip().lower()
                if sound_name not in contracts.SOUND_PRESETS:
                    raise ValueError(f"Invalid sound: {sound_name!r}")
                play_kwargs["sound_name"] = sound_name
            if "custom_file" in payload:
                play_kwargs["custom_file"] = _sound_custom_file(payload)
            res = notify_sound.play_sound_test(**play_kwargs)
            if not isinstance(res, dict):
                res = {"played": False}
            state = _state(cfg_file, cfg, rules_home)
            return {
                "ok": bool(res.get("played")),
                "action": action,
                "sound_result": res,
                "state": state,
            }
        else:
            if action in {"upsert_executor", "delete_executor", "add_model", "remove_model", "toggle_model"}:
                _edit_executor(action, payload, cfg, cfg_file.with_name("model-catalog.json"))
            elif action in {"upsert_slot", "delete_slot", "restore_slot", "reset_slot", "set_tiers", "register_model_slot"}:
                _edit_slots(action, payload, cfg, cfg_file.with_name("model-catalog.json"))
            elif action in {"set_ui_verify", "reset_ui_verify"}:
                _edit_ui_verify(action, payload, cfg)
            elif action in {"set_worker_view", "reset_worker_view"}:
                _edit_worker_view(action, payload, cfg)
            elif action in {"set_sound", "reset_sound"}:
                _edit_sound(action, payload, cfg)
            elif action in {"set_delivery", "reset_delivery"}:
                _edit_delivery(action, payload, cfg)
            elif action in {"set_research", "reset_research"}:
                _edit_research(action, payload, cfg)
            elif action in {"set_execution_profile", "reset_execution_profile"}:
                _edit_execution_profile(action, payload, cfg)
            elif action == "set_compute_pool":
                _edit_compute_pool(action, payload, cfg)
            elif action in {"set_sre_webhook", "reset_sre_webhook"}:
                _edit_sre_webhook(action, payload, cfg)
            else:
                raise ValueError(f"Unknown config action: {action}")
            state = _state(cfg_file, cfg, rules_home)
            model_stack._atomic_write_json(cfg_file, cfg)
    return {"ok": True, "action": action, "state": state}


def render_config_html(
    *,
    initial_state: Mapping[str, Any],
    api_token: str = "",
    embedded: bool = False,
) -> str:
    import json

    bootstrap = json.dumps({"state": dict(initial_state), "token": api_token}, ensure_ascii=True)
    # Application/json script blocks are still parsed as raw HTML script text.
    bootstrap = bootstrap.replace("<", "\\u003c")
    return (_CONFIG_PAGE.replace("<!--mode-->", ' class="embedded"' if embedded else "")
            .replace("<!--bootstrap-->", bootstrap))


_CONFIG_PAGE = r'''<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Herdr Flow 配置中心</title>
<style>
:root{color-scheme:dark;--bg:#101319;--panel:#191f29;--line:#353f4e;--text:#eef2f9;--dim:#a8b4c6;--accent:#8ee3c8}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:15px/1.55 system-ui,sans-serif}
main{max-width:1180px;margin:auto;padding:clamp(16px,4vw,48px)}.embedded main{padding:20px}
h1,h2,h3,p{margin:0}h1{font-size:clamp(26px,5vw,44px);letter-spacing:-.035em}h2{font-size:20px}h3{font-size:16px}
.kicker{color:var(--accent);font:600 12px monospace;letter-spacing:.15em}small,.muted{color:var(--dim)}code,pre{font-family:monospace;overflow-wrap:anywhere}pre{white-space:pre-wrap;margin:5px 0 12px}
nav,.bar{display:flex;align-items:center;flex-wrap:wrap;gap:8px}nav{border-bottom:1px solid var(--line);margin-top:24px;padding-bottom:10px}.bar{margin:10px 0}.bar h2{margin-right:auto}
button,input,select{font:inherit;color:inherit;border:1px solid var(--line);border-radius:6px;background:#111720;padding:6px 10px;min-width:0}button{cursor:pointer}button:hover{border-color:var(--accent)}:focus-visible{outline:2px solid var(--accent);outline-offset:3px}
[aria-pressed=true],.primary{color:#0d211a;background:var(--accent);border-color:var(--accent)}.danger{color:#f8a8ad}
.grid,.fields{display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(min(100%,290px),1fr))}.fields{gap:8px;grid-template-columns:repeat(auto-fit,minmax(min(100%,160px),1fr));margin:10px 0}
article{min-width:0;padding:16px;background:var(--panel);border:1px solid var(--line);border-radius:10px;overflow-wrap:anywhere}article>details{border-top:1px solid var(--line);padding-top:8px;margin-top:8px}summary{cursor:pointer}label.field{display:grid;gap:4px;color:var(--dim);font-size:13px}label.field input:not([type=checkbox]),label.field select{width:100%}
.badge{font:12px monospace;color:var(--dim);border:1px solid var(--line);border-radius:20px;padding:4px 8px}.ready{color:var(--accent)}.models{max-height:300px;overflow:auto}.row{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:6px 0;border-bottom:1px solid var(--line)}.row:last-child{border:0}
#notice{min-height:24px;margin-top:8px;color:var(--accent)}#notice.error{color:#f8a8ad}form{margin:10px 0 0}button:disabled{opacity:.5;cursor:default}
</style></head>
<body<!--mode-->><main><header><div class="kicker">HERDR FLOW / LOCAL SETTINGS</div>
<h1>配置中心</h1><p class="muted">管理本机的编码代理、选模策略与仓库规则。</p><code id="path" class="muted"></code></header>
<nav aria-label="配置分类" id="nav"></nav><p id="notice" role="status"></p><section id="content" aria-label="当前配置"></section>
<noscript>请启用 JavaScript 以编辑配置。</noscript></main>
<script id="bootstrap" type="application/json"><!--bootstrap--></script>
<script>
'use strict';
const boot=JSON.parse(document.getElementById('bootstrap').textContent);
const tabs=['执行器与可用模型','逻辑槽位与档位池','仓库 Rules 插件','视觉验证'];
const $=id=>document.getElementById(id);
const el=(tag,text,cls)=>{const n=document.createElement(tag);if(text!=null)n.textContent=text;if(cls)n.className=cls;return n};
const append=(node,...children)=>{node.append(...children.filter(Boolean));return node};
const badge=(text,ready=false)=>el('span',text,ready?'badge ready':'badge');
const button=(text,fn,cls)=>{const b=el('button',text,cls);b.type='button';b.onclick=fn;return b};
const confirmAction=(label,confirmLabel,fn)=>{const wrap=el('span',null,'bar');const reset=()=>{wrap.replaceChildren(button(label,()=>{wrap.replaceChildren(button(confirmLabel,fn,'danger'),button('取消',reset))},'danger'))};reset();return wrap};
const box=(...children)=>append(el('div',null,'bar'),...children);
const field=(text,input)=>append(el('label',text,'field'),input);
const input=(value='',opts={})=>Object.assign(el('input'),{value,...opts});
const checkbox=checked=>input('',{type:'checkbox',checked:Boolean(checked)});
const select=(value,options)=>{const n=el('select');for(const [v,text] of options)n.add(new Option(text,v));n.value=value;return n};
const form=(fields,caption,fn)=>{const f=el('form');const submit=el('button',caption,'primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();try{fn()}catch(err){notice(err.message,true)}};return append(f,append(el('div',null,'fields'),...fields),submit)};
const detail=(title,...children)=>append(el('details'),el('summary',title),...children);
const tierNames=['high','mid','low','audit'];
let state=boot.state,tab=0,busy=false,creating=false;
function notice(message,error=false){$('notice').textContent=message;$('notice').classList.toggle('error',error)}
async function mutate(action,payload={}){
  if(busy)return;busy=true;$('content').inert=true;notice('正在保存…');
  try{
    const res=await fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json','X-Hflow-Token':boot.token},body:JSON.stringify({action,payload})});
    const reply=await res.json();if(!res.ok||!reply.ok)throw Error(reply.error||'无法保存配置');
    state=reply.state;creating=false;notice(action==='refresh_catalog'?'模型目录已刷新':'已保存到本机');render();
  }catch(err){notice(err.message,true)}finally{busy=false;$('content').inert=false}
}
function args(input,label){
  if(!input.value.trim())return [];
  const list=JSON.parse(input.value);if(!Array.isArray(list)||list.some(x=>typeof x!=='string'))throw Error(label+'须为 JSON 字符串数组');return list;
}
function executorForm(ex={}){
  const id=input(ex.id||'',{required:true,readOnly:Boolean(ex.id)}),label=input(ex.label||''),bin=input(ex.bin||''),
    flag=input(ex.model_flag??'--model'),family=input(ex.default_family||''),quota=input(ex.quota_bucket||''),
    extra=input(JSON.stringify(ex.extra_args||[])),
    headless=input(ex.headless_args===null?'':JSON.stringify(ex.headless_args||['-p']),{placeholder:'使用默认参数'}),
    addDir=checkbox(ex.supports_add_dir),readonly=checkbox(ex.supports_readonly);
  return form([field('执行器 ID',id),field('显示名称',label),field('二进制命令或路径',bin),field('选模参数',flag),
    field('默认模型族',family),field('配额分组',quota),field('交互参数（JSON 数组）',extra),field('无头参数（JSON 数组）',headless),
    field('支持 --add-dir',addDir),field('支持只读',readonly)],ex.id?'保存执行器':'添加执行器',()=>{
      const changes={cli:id.value.trim()};
      for(const [k,v] of Object.entries({label:label.value.trim(),bin:bin.value.trim(),model_flag:flag.value.trim(),
        default_family:family.value.trim(),quota_bucket:quota.value.trim(),extra_args:args(extra,'交互参数'),
        headless_args:headless.value.trim()?args(headless,'无头参数'):null,
        supports_add_dir:addDir.checked,supports_readonly:readonly.checked})){
        const previous=k.startsWith('supports_')?Boolean(ex[k]):ex[k];
        if(ex.id?JSON.stringify(v)!==JSON.stringify(previous):v!=='')changes[k]=v;
      }
      mutate('upsert_executor',changes);
    });
}
function splitList(value){return String(value||'').split(',').map(s=>s.trim()).filter(Boolean)}
function providersOf(ex){
  const names=new Set([...(ex.allow_providers||[]),...(ex.deny_providers||[])]);
  for(const m of ex.models||[]){
    const id=String(m.model_id||''),slash=id.indexOf('/');
    if(slash>0)names.add(id.slice(0,slash));
    const provider=String(m.provider||'').split('/')[0].trim();
    if(provider)names.add(provider);
  }
  for(const slot of state.slots||[]){
    if(slot.cli!==ex.id)continue;
    for(const item of [...(slot.allow_providers||[]),...(slot.deny_providers||[])])if(item)names.add(item);
  }
  return [...names];
}
function executorProviders(ex){
  const names=providersOf(ex);
  if(ex.id!=='omp'&&!names.length)return null;
  const allow=new Set((ex.allow_providers&&ex.allow_providers.length?ex.allow_providers:
    ((state.slots||[]).find(s=>s.cli===ex.id&&(s.allow_providers||[]).length)||{}).allow_providers)||[]);
  const deny=new Set((ex.deny_providers&&ex.deny_providers.length?ex.deny_providers:
    ((state.slots||[]).find(s=>s.cli===ex.id&&(s.deny_providers||[]).length)||{}).deny_providers)||[]);
  const allowBoxes=names.map(name=>{const box=checkbox(allow.has(name));box.dataset.provider=name;return append(el('label'),box,' '+name)});
  const denyBoxes=names.map(name=>{const box=checkbox(deny.has(name));box.dataset.provider=name;return append(el('label'),box,' '+name)});
  const allowExtra=input([...allow].filter(name=>!names.includes(name)).join(', '),{placeholder:'额外允许，逗号分隔'});
  const denyExtra=input([...deny].filter(name=>!names.includes(name)).join(', '),{placeholder:'额外拒绝，逗号分隔'});
  return detail('Provider 开关',el('small','勾选允许/拒绝的 provider。允许列表为空表示不限制。'),
    names.length?append(el('div'),el('small','允许'),...allowBoxes):null,
    names.length?append(el('div'),el('small','拒绝'),...denyBoxes):null,
    form([field('允许 providers',allowExtra),field('拒绝 providers',denyExtra)],'保存 Provider 开关',()=>{
      const allowList=[...allowBoxes.filter(n=>n.querySelector('input').checked).map(n=>n.querySelector('input').dataset.provider),...splitList(allowExtra.value)];
      const denyList=[...denyBoxes.filter(n=>n.querySelector('input').checked).map(n=>n.querySelector('input').dataset.provider),...splitList(denyExtra.value)];
      mutate('upsert_executor',{cli:ex.id,allow_providers:allowList,deny_providers:denyList});
    }));
}
function executor(ex){
  const id=ex.id,enabled=checkbox(ex.enabled),model=input('',{required:true}),name=input(),family=input();
  enabled.onchange=()=>{const next=enabled.checked;enabled.checked=ex.enabled;mutate('upsert_executor',{cli:id,enabled:next})};
  const card=el('article'),rows=el('div',null,'models');
  for(const m of ex.models||[]){
    const toggle=checkbox(!m.disabled);toggle.onchange=()=>{const next=toggle.checked;toggle.checked=!m.disabled;mutate('toggle_model',{cli:id,model_id:m.model_id,enabled:next})};
    const control=append(el('label'),toggle,' '+(m.display_name||m.model_id));
    const meta=el('small',`${m.model_id} · ${m.family||'unknown'} · ${m.source==='config'?'自定义':m.source||'发现'}`);
    const bound=(state.slots||[]).some(s=>s.cli===id&&(s.model_id===m.model_id||((s.resolved||{}).model_id===m.model_id)||((s.resolved||{}).effective_model===m.model_id)));
    const actions=append(el('div',null,'bar'),
      (!m.disabled&&ex.enabled&&!bound&&m.registrable!==false)?button('+ 注册 Slot',()=>mutate('register_model_slot',{cli:id,model_id:m.model_id})):null,
      m.source==='config'?button('移除',()=>mutate('remove_model',{cli:id,model_id:m.model_id}),'danger'):null);
    rows.append(append(el('div',null,'row'),append(el('div'),control,el('br'),meta),actions.childElementCount?actions:null));
  }
  const flags=[...(ex.deprecated_flags||[]),...(ex.runtime_reject_flags||[])].join(', ')||'-';
  const zombies=(ex.zombie_disabled_models||[]).map(z=>z.model_id||z).filter(Boolean);
  return append(card,box(el('h3',ex.label||id),badge(ex.builtin?'内置':'自定义'),badge(ex.installed?'已安装':'未找到命令',ex.installed),
      badge(ex.manifest_source||'builtin')),
    el('code',ex.bin||id,'muted'),el('small','清单来源 '+(ex.manifest_source||'builtin')+' · 弃用/拒收旗标 '+flags),
    zombies.length?el('small','僵尸禁用模型：'+zombies.join(', ')) :null,
    box(append(el('label'),enabled,' 启用执行器')),
    executorProviders(ex),
    detail('执行器设置',executorForm(ex),!ex.builtin?confirmAction('删除执行器','确认删除 '+id,()=>mutate('delete_executor',{cli:id})):null),
    detail(`可用模型 · ${(ex.models||[]).length}`,rows.childElementCount?rows:el('p','暂无模型。可刷新目录或手动添加。','muted'),
      form([field('模型 ID',model),field('显示名称',name),field('模型族',family)],'添加模型',()=>{
        const payload={cli:id,model_id:model.value.trim()};if(name.value.trim())payload.display_name=name.value.trim();
        if(family.value.trim())payload.family=family.value.trim();mutate('add_model',payload);
      })));
}
function slotForm(s={},index=0){
  const id=input(s.slot||'',{required:true,readOnly:Boolean(s.slot)}),execs=state.executors||[];
  const cliOptions=execs.map(x=>[x.id,x.label||x.id]);if(s.cli&&!cliOptions.some(x=>x[0]===s.cli))cliOptions.push([s.cli,s.cli]);
  const policies=['track_latest','track_family','pin','canary','native'];
  const selected=s.mode==='pin'?'pin':(policies.includes(s.policy)?s.policy:(s.mode||'adaptive'));
  const cli=select(s.cli||execs[0]?.id,cliOptions),tier=select(s.tier||'mid',tierNames.map(t=>[t,t])),
    mode=select(selected,[['adaptive','自动优选'],['track_latest','追踪最新'],['track_family','追踪谱系'],
      ['pin','固定模型'],['canary','金丝雀'],['native','原生默认']]),
    model=input(s.model_id||''),fallback=input(s.fallback_model||''),list=el('datalist'),
    lineage=input(s.lineage||''),allow=input((s.allow_providers||[]).join(', ')),
    deny=input((s.deny_providers||[]).join(', ')),canary=input(s.canary_model||''),
    ratio=input(s.canary_ratio??0,{type:'number',min:'0',max:'1',step:'0.05'});
  list.id='candidates-'+index;model.setAttribute('list',list.id);fallback.setAttribute('list',list.id);canary.setAttribute('list',list.id);
  const update=()=>{const models=cli.value===s.cli&&s.candidates?.length?s.candidates:execs.find(x=>x.id===cli.value)?.models||[];
    list.replaceChildren(...models.filter(m=>!m.disabled).map(m=>new Option(m.display_name||m.model_id,m.model_id)));
    model.disabled=mode.value!=='pin';model.required=!model.disabled;
    const canaryOn=mode.value==='canary'||mode.value==='pin';canary.disabled=!canaryOn;ratio.disabled=mode.value!=='canary'};
  cli.onchange=update;mode.onchange=update;update();
  const resolved=s.resolved||{};
  const patterns=(s.include_patterns||[]).join(', ')||'(内置通配或空)';
  const pinState=!s.model_id?'未固定':(s.pin_in_catalog?'仍在目录':'不在目录');
  const lock=s.literal_lock?' · 字面量锁':'';
  const canaryStatus=s.canary_status||{};
  return append(el('article'),box(el('h3',s.slot||'新增逻辑槽位'),s.slot?badge(resolved.model_id||'原生默认'):null,
      s.slot?badge('pin '+pinState,Boolean(s.pin_in_catalog)):null,s.slot?badge('policy '+(s.policy||s.mode||'adaptive')):null),
    s.slot?el('small',(resolved.reason||resolved.source||'')+' · include_patterns: '+patterns+' · pin '+pinState+lock
      +' · policy '+(s.policy||'')+' · previous_stable '+(s.previous_stable||'-')
      +' · canary '+(canaryStatus.enabled?'on':'off')+' '+(canaryStatus.canary_model||s.canary_model||'-')):null,list,
    form([field('槽位 ID',id),field('执行器',cli),field('档位',tier),field('选模模式',mode),field('固定模型 ID',model),
      field('金丝雀模型',canary),field('金丝雀比例',ratio),field('谱系 lineage',lineage),
      field('允许 providers',allow),field('拒绝 providers',deny),field('兜底模型',fallback)],s.slot?'保存槽位':'添加槽位',()=>{
      const payload={slot:id.value.trim(),cli:cli.value,tier:tier.value,mode:mode.value,
        fallback_model:fallback.value.trim(),lineage:lineage.value.trim(),
        allow_providers:splitList(allow.value),deny_providers:splitList(deny.value)};
      if(mode.value==='pin')payload.model_id=model.value.trim();
      else if(mode.value==='canary'){
        payload.canary_model=canary.value.trim();
        if(canary.value.trim())payload.model_id=canary.value.trim();
        payload.canary_ratio=ratio.valueAsNumber;
      }else payload.model_id='';
      if(policies.includes(mode.value))payload.policy=mode.value;
      if((mode.value==='pin'||mode.value==='canary')&&canary.value.trim())payload.canary_model=canary.value.trim();
      mutate('upsert_slot',payload);
    }),
    s.slot?box(confirmAction('删除槽位','确认删除 '+s.slot,()=>mutate('delete_slot',{slot:s.slot})),
      s.builtin&&s.customized?button('恢复默认设置',()=>mutate('reset_slot',{slot:s.slot})):null):null);
}
function deletedBuiltins(){
  const items=state.deleted_builtin_slots||[];if(!items.length)return null;
  return append(el('article'),el('h3','已删除的内置槽位'),el('small','点击即可重新加回默认槽位与档位池。'),
    box(...items.map(name=>button('恢复 '+name,()=>mutate('restore_slot',{slot:name})))));
}
function tiers(){
  const inputs=tierNames.map(t=>input((state.tiers?.[t]||[]).join(', ')));
  return append(el('article'),el('h3','四档候选池'),el('small','填写槽位 ID，以逗号分隔。靠前的槽位优先。'),
    form(tierNames.map((t,i)=>field(t,inputs[i])),'保存档位池',()=>{
      const changed={};
      for(const [i,tier] of tierNames.entries()){
        const names=splitList(inputs[i].value);
        if(JSON.stringify(names)!==JSON.stringify(state.tiers?.[tier]||[]))changed[tier]=names;
      }
      if(Object.keys(changed).length)mutate('set_tiers',{tiers:changed});
      else notice('档位池未更改');
    }));
}
function rule(pack){
  const pretty=value=>JSON.stringify(value,null,2);
  return append(el('article'),box(el('h3',pack.title||pack.pack_id),badge(pack.enabled?'已启用':'已禁用',pack.enabled)),
    el('code',pack.pack_id,'muted'),detail('匹配条件',el('pre',pretty(pack.match||{}))),
    detail('阶段门禁',el('pre',pretty(pack.stages||{})),pack.min_risk_tier?el('p','最低风险档位：'+pack.min_risk_tier):null,
      pack.check_script?el('p','已配置本地检查脚本'):null));
}
function uiVerify(){
  const settings=state.ui_verify;
  const labels={off:'关闭（off）',auto:'自动识别 UI（auto）',always:'始终验证（always）',
    hybrid:'视频 + 关键帧（hybrid）',video:'视频理解（video）',keyframes:'关键帧截图（keyframes）',
    p0:'仅 P0 阻断（p0）',p1:'P0 与 P1 均阻断（p1）',never:'仅提示不阻断（never）'};
  const choices=values=>values.map(v=>[v,labels[v]||v]);
  const reviewerOptions=settings.reviewer_options.map(v=>[v,v||'自动（优先 agy Gemini）']);
  if(!settings.reviewer_options.includes(settings.reviewer))reviewerOptions.push([settings.reviewer,settings.reviewer]);
  const mode=select(settings.mode,choices(settings.modes)),reviewer=select(settings.reviewer,reviewerOptions),
    reviewMode=select(settings.review_mode,choices(settings.review_modes)),
    duration=input(settings.max_duration_secs,{type:'number',min:5,max:300,step:1,required:true}),
    blockOn=select(settings.block_on,choices(settings.block_on_options)),
    dualReview=checkbox(settings.dual_review),cleanupRaw=checkbox(settings.cleanup_raw_capture);
  const f=el('form'),submit=el('button','保存','primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();try{
    const values={mode:mode.value,reviewer:reviewer.value,review_mode:reviewMode.value,
      max_duration_secs:duration.valueAsNumber,block_on:blockOn.value,
      dual_review:dualReview.checked,cleanup_raw_capture:cleanupRaw.checked};
    const changes=Object.fromEntries(Object.entries(values).filter(([key,value])=>value!==settings[key]));
    if(Object.keys(changes).length)mutate('set_ui_verify',changes);
  }catch(err){notice(err.message,true)}};
  return append(el('article'),append(f,append(el('div',null,'fields'),
    field('验证模式',mode),field('审查者',reviewer),field('审查模式',reviewMode),
    field('最长录制时间（秒）',duration),field('阻断阈值',blockOn),
    field('双轨复核（视频+关键帧）',dualReview),field('发布后清理原始抓拍',cleanupRaw)),
    box(submit,button('恢复默认',()=>mutate('reset_ui_verify')))));
}
function computePool(){
  const pool=state.compute_pool||{};
  const modes=(pool.modes&&pool.modes.length)?pool.modes:['off','auto','remote'];
  const modeValue=modes.includes(pool.mode)?pool.mode:'off';
  const enabled=checkbox(pool.enabled), mode=select(modeValue,modes.map(v=>[v,v]));
  const hosts=input((pool.hosts||[]).join(', ')), exclude=input((pool.exclude_hosts||[]).join(', '));
  const slots=input(Object.entries(pool.max_slots||{}).map(([k,v])=>k+'='+v).join(', '));
  const uiHost=input(pool.ui_host||'auto'), verifyHost=input(pool.verify_host||'');
  const shard=checkbox(pool.shard_verify!==false), cache=checkbox(pool.verify_cache_enabled!==false),
    fallback=checkbox(pool.fallback_local!==false);
  return append(el('article'),el('h3','计算池'),el('small','写入 $HFLOW_HOME/config.json 的 compute_pool。'),
    form([field('启用',enabled),field('模式',mode),field('主机',hosts),field('排除',exclude),
      field('槽位上限 host=N',slots),field('界面主机',uiHost),field('验证主机',verifyHost),
      field('分片验证',shard),field('验证缓存',cache),field('失败回退本机',fallback)],'保存计算池',()=>{
      const slotMap={};
      for(const part of splitList(slots.value)){
        const eq=part.indexOf('=');
        if(eq<=0)throw Error('槽位须为 host=N');
        const n=Number(part.slice(eq+1));
        if(!Number.isInteger(n))throw Error('槽位须为整数');
        slotMap[part.slice(0,eq)]=n;
      }
      const values={enabled:enabled.checked,mode:mode.value,hosts:splitList(hosts.value),
        exclude_hosts:splitList(exclude.value),max_slots:slotMap,ui_host:uiHost.value.trim()||'auto',
        verify_host:verifyHost.value.trim(),shard_verify:shard.checked,
        verify_cache_enabled:cache.checked,fallback_local:fallback.checked};
      const current={enabled:Boolean(pool.enabled),mode:pool.mode||'off',hosts:pool.hosts||[],
        exclude_hosts:pool.exclude_hosts||[],max_slots:pool.max_slots||{},ui_host:pool.ui_host||'auto',
        verify_host:pool.verify_host||'',shard_verify:pool.shard_verify!==false,
        verify_cache_enabled:pool.verify_cache_enabled!==false,fallback_local:pool.fallback_local!==false};
      const changes={};
      for(const [key,value] of Object.entries(values)){
        if(JSON.stringify(value)!==JSON.stringify(current[key]))changes[key]=value;
      }
      if(Object.keys(changes).length)mutate('set_compute_pool',changes);
      else notice('计算池未更改');
    }));
}
function sreWebhook(){
  const sre=state.sre_webhook||{};
  const enabled=checkbox(sre.enabled),url=input(sre.url||''),tokenEnv=input(sre.token_env||'');
  const tokenFile=input(sre.token_file||''),timeout=input(sre.timeout_secs??5,{type:'number',min:'1',max:'30',step:'1',required:true});
  const nodeMap=input(Object.entries(sre.node_map||{}).map(([k,v])=>k+'='+v).join(', '));
  const notify=checkbox(sre.notify_on_doctor),configured=Boolean(sre.token_configured);
  const f=el('form'),submit=el('button','保存 SRE Webhook','primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();try{
    const map={};
    for(const part of splitList(nodeMap.value)){
      const eq=part.indexOf('=');
      if(eq<=0)throw Error('Node Map 须为 alias=target');
      map[part.slice(0,eq).trim()]=part.slice(eq+1).trim();
    }
    const values={enabled:enabled.checked,url:url.value.trim(),token_env:tokenEnv.value.trim(),
      token_file:tokenFile.value.trim(),timeout_secs:timeout.valueAsNumber,node_map:map,notify_on_doctor:notify.checked};
    if(values.enabled&&!values.url)throw Error('启用时必须填写 Webhook URL');
    if(!values.token_env)throw Error('Token Env 不能为空');
    const current={enabled:Boolean(sre.enabled),url:sre.url||'',token_env:sre.token_env||'',token_file:sre.token_file||'',
      timeout_secs:sre.timeout_secs??5,node_map:sre.node_map||{},notify_on_doctor:Boolean(sre.notify_on_doctor)};
    const changes={};
    for(const [key,value] of Object.entries(values)){
      if(JSON.stringify(value)!==JSON.stringify(current[key]))changes[key]=value;
    }
    if(Object.keys(changes).length)mutate('set_sre_webhook',changes);
    else notice('SRE Webhook 未更改');
  }catch(err){notice(err.message,true)}};
  return append(el('article'),box(el('h3','SRE Webhook'),badge(configured?'Token 已配置':'Token 未配置',configured)),
    el('small','写入 $HFLOW_HOME/config.json 的 sre_webhook。Token 只读环境变量或文件，不写入配置。'),
    append(f,append(el('div',null,'fields'),
      field('启用',enabled),field('Webhook URL',url),field('Token Env 名',tokenEnv),field('Token 文件路径',tokenFile),
      field('超时（秒）',timeout),field('Node Map alias=target',nodeMap),field('Notify on Doctor',notify)),
      box(submit,button('重置 SRE Webhook',()=>mutate('reset_sre_webhook')))));
}
function workerView(){
  const wv=state.worker_view||{default_view:'hidden',options:['hidden','split','tabs'],env_override:''};
  const labels={hidden:'hidden (默认 · 不抢焦点)',split:'split (原位分屏)',tabs:'tabs (多标签页)'};
  const values=(wv.options&&wv.options.length?wv.options:['hidden','split','tabs']);
  const choices=values.map(v=>[v,labels[v]||v]);
  const current=choices.some(x=>x[0]===wv.default_view)?wv.default_view:'hidden';
  const view=select(current,choices);
  const f=el('form'),submit=el('button','保存','primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();mutate('set_worker_view',{default_view:view.value})};
  const hint=wv.env_override?('环境变量覆盖：'+wv.env_override):('当前默认 '+(wv.default_view||'hidden')+' · 出厂 hidden 不抢焦点');
  return append(el('article'),el('h3','子 coding-agent 视图'),el('small',hint),
    append(f,append(el('div',null,'fields'),field('默认视图',view)),
      box(submit,button('恢复默认',()=>mutate('reset_worker_view')))));
}
function soundSettings(){
  const s=state.sound||{enabled:true,sound:'cow-mooing',custom_file:'',on_failure:false,triggers:['deliver','closeout'],presets:['cow-mooing'],trigger_options:['deliver','closeout','run','audit','v1_batch']};
  const presets=(s.presets&&s.presets.length?s.presets:['cow-mooing']);
  const triggerOptions=(s.trigger_options&&s.trigger_options.length?s.trigger_options:['deliver','closeout','run','audit','v1_batch']);
  const activeTriggers=new Set(Array.isArray(s.triggers)?s.triggers:['deliver','closeout']);
  const choices=presets.map(v=>[v,v]);
  const current=choices.some(x=>x[0]===s.sound)?s.sound:(presets[0]||'cow-mooing');
  const enabled=checkbox(s.enabled!==false),onFailure=checkbox(Boolean(s.on_failure));
  const sound=select(current,choices);
  const custom=input(s.custom_file||'',{type:'text',placeholder:'可选，留空使用内置音效'});
  const triggerBoxes=Object.fromEntries(triggerOptions.map(t=>[t,checkbox(activeTriggers.has(t))]));
  const f=el('form'),submit=el('button','保存','primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();try{
    const triggers=triggerOptions.filter(t=>triggerBoxes[t].checked);
    const values={enabled:enabled.checked,on_failure:onFailure.checked,sound:sound.value,custom_file:custom.value};
    const changes=Object.fromEntries(Object.entries(values).filter(([key,value])=>value!==s[key]));
    const prevTriggers=Array.isArray(s.triggers)?s.triggers:['deliver','closeout'];
    if(JSON.stringify(triggers)!==JSON.stringify(prevTriggers))changes.triggers=triggers;
    if(Object.keys(changes).length)mutate('set_sound',changes);
  }catch(err){notice(err.message,true)}};
  const triggerLabels={deliver:'deliver（交付完成）',closeout:'closeout（收尾完成）',run:'run（单波 run 结束）',audit:'audit（独立审计）',v1_batch:'v1_batch（v1 批次）'};
  const hint='内置 cow-mooing（来自 hyper-vibekanban，Apache-2.0）。默认仅在 deliver / closeout 播放，多 Wave 终局可手动调 hflow sound play。HFLOW_SOUND / HFLOW_SOUND_FILE / HFLOW_SOUND_TRIGGERS 可覆盖。';
  return append(el('article'),el('h3','任务完成提示音（Completion Sound）'),el('small',hint),
    append(f,append(el('div',null,'fields'),
      field('启用提示音',enabled),field('失败时也播放',onFailure),
      field('内置音效',sound),field('自定义音频路径',custom),
      ...triggerOptions.map(t=>field(triggerLabels[t]||t,triggerBoxes[t]))),
      box(submit,button('试听',()=>mutate('test_sound',{sound:sound.value,custom_file:custom.value})),
        button('恢复默认',()=>mutate('reset_sound',{})))));
}
function researchSettings(){
  const settings=state.research;
  if(!settings)return null;
  const directory=input(settings.default_dir,{required:true});
  const directive=checkbox(settings.inject_directive),context=checkbox(settings.inject_context);
  const topics=input(settings.max_context_topics,{type:'number',min:'0',max:'50',step:'1',required:true});
  const chars=input(settings.max_context_chars,{type:'number',min:'0',max:'8000',step:'1',required:true});
  const autoIndex=checkbox(settings.auto_index_on_closeout),preserve=checkbox(settings.preserve_race_losers);
  const privacy=select(settings.privacy_check,[['block','阻止（block）'],['warn','警告（warn）'],['off','关闭（off）']]);
  const f=el('form'),submit=el('button','保存','primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();
    const values={default_dir:directory.value.trim(),inject_directive:directive.checked,inject_context:context.checked,
      max_context_topics:topics.valueAsNumber,max_context_chars:chars.valueAsNumber,
      auto_index_on_closeout:autoIndex.checked,privacy_check:privacy.value,preserve_race_losers:preserve.checked};
    const changes=Object.fromEntries(Object.entries(values).filter(([key,value])=>value!==settings[key]));
    if(Object.keys(changes).length)mutate('set_research',changes);
  };
  return append(el('article'),el('h3','项目研究沉淀'),
    el('small','这些默认设置适用于本机。研究目录相对于项目仓库根目录。'),
    append(f,append(el('div',null,'fields'),
      field('默认研究目录',directory),field('注入研究沉淀指引',directive),field('注入已有研究上下文',context),
      field('上下文主题数上限',topics),field('上下文字符数上限',chars),
      field('收尾时自动更新索引',autoIndex),field('收录研究材料时的隐私检查',privacy),field('保留未获选的赛马研究',preserve)),
      box(submit,button('恢复默认',()=>mutate('reset_research')))));
}
function deliverySettings(){
  const d=state.delivery||{};
  const modeLabels={manual:'manual（只计划）',judge:'judge（高阶裁判）',strict:'strict（双裁判）'};
  const choice=values=>values.map(v=>[v,modeLabels[v]||v]);
  const modeValues=(d.autonomy_modes&&d.autonomy_modes.length)?d.autonomy_modes:['manual','judge','strict'];
  const targetValues=(d.targets&&d.targets.length)?d.targets:['pr_auto_merge'];
  const slotValues=(d.judge_slot_options&&d.judge_slot_options.length)?d.judge_slot_options:['high'];
  const slotOptions=slotValues.map(v=>[v,v]);
  if(d.judge_slot&&!slotValues.includes(d.judge_slot))slotOptions.push([d.judge_slot,d.judge_slot]);
  const autonomy=select(modeValues.includes(d.autonomy)?d.autonomy:modeValues[0],choice(modeValues));
  const target=select(targetValues.includes(d.default_target)?d.default_target:targetValues[0],targetValues.map(v=>[v,v]));
  const slot=select(d.judge_slot&&slotOptions.some(x=>x[0]===d.judge_slot)?d.judge_slot:'high',slotOptions);
  const confidence=input(d.min_confidence??0.8,{type:'number',min:'0',max:'1',step:'0.01',required:true});
  const rounds=input(d.max_fix_rounds??2,{type:'number',min:'0',max:'10',step:'1',required:true});
  const timeout=input(d.ci_timeout_secs??900,{type:'number',min:'30',max:'7200',step:'1',required:true});
  const judgeTimeout=input(d.judge_timeout_secs??300,{type:'number',min:'30',max:'1800',step:'1',required:true});
  const dual=checkbox(d.dual_for_high_risk!==false),inbox=checkbox(d.notify_inbox!==false),notify=checkbox(Boolean(d.notify_on_delivered));
  const f=el('form'),submit=el('button','保存','primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();try{
    const values={autonomy:autonomy.value,default_target:target.value,judge_slot:slot.value,
      min_confidence:confidence.valueAsNumber,max_fix_rounds:rounds.valueAsNumber,
      ci_timeout_secs:timeout.valueAsNumber,judge_timeout_secs:judgeTimeout.valueAsNumber,
      dual_for_high_risk:dual.checked,notify_inbox:inbox.checked,notify_on_delivered:notify.checked};
    const changes=Object.fromEntries(Object.entries(values).filter(([key,value])=>value!==d[key]));
    if(Object.keys(changes).length)mutate('set_delivery',changes);
  }catch(err){notice(err.message,true)}};
  return append(el('article'),el('h3','自主交付与高阶裁判（Autonomous Delivery）'),
    el('small','manual 只出计划；judge / strict 由异构高阶 Release Judge 放行后按仓库标准落地。'),
    append(f,append(el('div',null,'fields'),
      field('自主级别',autonomy),field('默认落地目标',target),field('裁判槽位',slot),
      field('最低置信度',confidence),field('最大修复轮次',rounds),field('CI 超时（秒）',timeout),
      field('裁判超时（秒）',judgeTimeout),
      field('高风险双裁判',dual),field('Inbox 升级通知',inbox),field('交付成功也通知',notify)),
      box(submit,button('恢复默认',()=>mutate('reset_delivery')))));
}
function executionProfile(){
  const ep=state.execution_profile||{profile:'balanced',options:['balanced','turbo'],local_max_concurrent:32,
    race_candidates:5,speculative_repair:true,speculative_repair_runners:2,
    speculative_repair_mode:'quality_gated',speculative_repair_modes:['quality_gated','best_of_all'],
    speculative_repair_min_score:0.85,min_race_quality_score:0.70,min_quality_reliability:0.65,
    parallel_qa:true,parallel_worktree_prep:true,local_only:true,allow_fast_models:false,env_override:''};
  const labels={balanced:'Balanced（均衡）',turbo:'Turbo（加速）'};
  const values=(ep.options&&ep.options.length)?ep.options:['balanced','turbo'];
  const choices=values.map(v=>[v,labels[v]||v]);
  const current=choices.some(x=>x[0]===ep.profile)?ep.profile:values[0];
  const profile=select(current,choices);
  const repairModeLabels={quality_gated:'质量门禁优先（quality_gated）',best_of_all:'全跑择优（best_of_all）'};
  const repairModes=(ep.speculative_repair_modes&&ep.speculative_repair_modes.length)?ep.speculative_repair_modes:['quality_gated','best_of_all'];
  const repairModeChoices=repairModes.map(v=>[v,repairModeLabels[v]||v]);
  const currentRepairMode=repairModeChoices.some(x=>x[0]===ep.speculative_repair_mode)?ep.speculative_repair_mode:repairModes[0];
  const repairMode=select(currentRepairMode,repairModeChoices);
  const localMax=input(ep.local_max_concurrent??32,{type:'number',min:'1',max:'64',step:'1',required:true});
  const race=input(ep.race_candidates??5,{type:'number',min:'2',max:'64',step:'1',required:true});
  const runners=input(ep.speculative_repair_runners??2,{type:'number',min:'2',max:'4',step:'1',required:true});
  const repairMinScore=input(ep.speculative_repair_min_score??0.85,{type:'number',min:'0',max:'1',step:'any',required:true});
  const raceMinScore=input(ep.min_race_quality_score??0.70,{type:'number',min:'0',max:'1',step:'any',required:true});
  const minReliability=input(ep.min_quality_reliability??0.65,{type:'number',min:'0',max:'1',step:'any',required:true});
  const repair=checkbox(ep.speculative_repair!==false),qa=checkbox(ep.parallel_qa!==false),
    prep=checkbox(ep.parallel_worktree_prep!==false);
  const f=el('form'),submit=el('button','保存','primary');submit.type='submit';
  f.onsubmit=e=>{e.preventDefault();try{
    const values={profile:profile.value,local_max_concurrent:localMax.valueAsNumber,race_candidates:race.valueAsNumber,
      speculative_repair_runners:runners.valueAsNumber,speculative_repair_mode:repairMode.value,
      speculative_repair_min_score:repairMinScore.valueAsNumber,min_race_quality_score:raceMinScore.valueAsNumber,
      min_quality_reliability:minReliability.valueAsNumber,speculative_repair:repair.checked,parallel_qa:qa.checked,
      parallel_worktree_prep:prep.checked};
    const changes=Object.fromEntries(Object.entries(values).filter(([key,value])=>value!==ep[key]));
    if(Object.keys(changes).length)mutate('set_execution_profile',changes);
  }catch(err){notice(err.message,true)}};
  const override=ep.env_override?('环境变量覆盖：'+ep.env_override+'（HFLOW_PROFILE / HFLOW_TURBO）。'):'';
  return append(el('article'),el('h3','执行性能档位（Balanced / Turbo）'),
    el('small',override+'Turbo 严格本机执行，不自动跨机、不切 fast 模型。质量优先门禁：低档/低可靠度不入竞速、异构审计达标才胜出。'),
    box(badge('local_only 固定开启',ep.local_only!==false),badge('allow_fast_models 固定关闭',ep.allow_fast_models===false)),
    box(button('切换 Balanced',()=>mutate('set_execution_profile',{profile:'balanced'}),current==='balanced'?'primary':''),
      button('切换 Turbo',()=>mutate('set_execution_profile',{profile:'turbo'}),current==='turbo'?'primary':'')),
    append(f,append(el('div',null,'fields'),
      field('执行档位',profile),field('本机最大并发',localMax),field('赛马默认路数',race),
      field('失败后竞速修补',repair),field('竞速修补路数',runners),field('竞速修补胜出策略',repairMode),
      field('修补提前胜出最低分',repairMinScore),field('赛马/修补最低合格分',raceMinScore),field('竞速准入最低可靠度',minReliability),
      field('并行 QA',qa),field('并行准备工作区',prep)),
      box(submit,button('恢复默认',()=>mutate('reset_execution_profile')))));
}
function driftBanner(){
  const drifts=state.drifts||[];
  const card=el('article');card.id='drift-banner';
  append(card,el('h3','模型漂移（只读）'),el('small','仅展示检测结果，不会自动修改 pin。'));
  if(!drifts.length){card.append(el('p','当前未检测到模型漂移。','muted'));return card}
  const list=el('div');
  for(const d of drifts){
    const row=append(el('div',null,'row'),el('div','['+(d.severity||'')+'] '+(d.kind||'')+' '+(d.cli||'')+' '+(d.slot||'')+' '+(d.message||'')));
    if(d.kind==='new_flagship'&&d.cli&&d.target_model){
      const ex=(state.executors||[]).find(item=>item.id===d.cli);
      const model=ex&&(ex.models||[]).find(item=>item.model_id===d.target_model);
      if(ex&&ex.enabled&&model&&!model.disabled&&model.registrable!==false){
        row.append(button('注册为新 Slot',()=>mutate('register_model_slot',{cli:d.cli,model_id:d.target_model})));
      }
    }
    list.append(row);
  }
  card.append(list);
  return card;
}
function unregisteredBanner(){
  const items=state.unregistered_models||[];
  const card=el('article');card.id='unregistered-banner';
  append(card,el('h3','发现的新模型（一键注册 Slot）'));
  if(!items.length){card.append(el('p','当前所有已发现的可用新模型均已覆盖，点击上方刷新目录可重新探测。','muted'));return card}
  const list=el('div');
  for(const item of items){
    const allowed=item.readonly_capable?tierNames:tierNames.filter(t=>t!=='audit'),suggested=item.suggested_tier||'mid',
      chosen=allowed.includes(suggested)?suggested:(allowed.includes('mid')?'mid':allowed[0]),
      slot=input(item.suggested_slot||''),tier=select(chosen,allowed.map(t=>[t,t])),
      policy=select(item.suggested_policy||'pin',[['pin','pin'],['track_family','track_family']]);
    list.append(append(el('div',null,'row'),
      append(el('div'),el('div',(item.cli||'')+' · '+(item.model_id||'')),
        el('small',(item.family||'unknown')+' / '+(item.subfamily||'-'))),
      append(el('div',null,'bar'),field('槽位',slot),field('档位',tier),field('策略',policy),
        button('一键注册 Slot',()=>mutate('register_model_slot',{cli:item.cli,model_id:item.model_id,slot:slot.value.trim(),tier:tier.value,policy:policy.value,add_to_tier:true}),'primary'))));
  }
  card.append(list);
  return card;
}
function adaptEventText(ev){
  const when=ev.created_at||ev.ts||ev.time||'';
  const kind=ev.kind||ev.signal_kind||ev.type||ev.event||'';
  const flags=Array.isArray(ev.flags)?ev.flags.filter(Boolean).join(','):'';
  return [when, ev.cli||'', ev.slot?('slot '+ev.slot):'', kind, ev.model_id?('model '+ev.model_id):'', ev.status||'', ev.detail||ev.reason||ev.message||'', flags?('flags '+flags):''].filter(Boolean).join(' ');
}
function adaptBanner(){
  const events=state.adapt_events||[];
  const card=el('article');card.id='adapt-banner';
  append(card,el('h3','适配事件（只读）'),el('small','最近捕获的执行器适配与漂移事件（created_at、cli、slot、kind、model_id、status、detail/reason）。'));
  if(!events.length){card.append(el('p','暂无适配事件。','muted'));return card}
  const list=el('div');
  for(const ev of events){
    list.append(el('div',adaptEventText(ev),'row'));
  }
  card.append(list);
  return card;
}
function render(){
  $('path').textContent=state.config_path||'';
  $('nav').replaceChildren(...tabs.map((name,i)=>{const b=button(name,()=>{tab=i;creating=false;render();$('nav').children[i].focus()});
    b.setAttribute('aria-pressed',String(tab===i));return b}));
  const content=$('content'),grid=el('div',null,'grid'),banner=driftBanner(),unregistered=unregisteredBanner(),adapt=adaptBanner();
  if(tab===0){
    const controls=box(el('h2','编码代理'),button('刷新模型目录',()=>mutate('refresh_catalog')),
      button(creating?'取消新增':'新增执行器',()=>{creating=!creating;render()},'primary'));
    append(grid,...(state.executors||[]).map(executor));
    content.replaceChildren(...[banner,unregistered,adapt,controls,executionProfile(),workerView(),deliverySettings(),researchSettings(),computePool(),sreWebhook(),soundSettings(),creating?append(el('article'),executorForm()):null,grid].filter(Boolean));
  }else if(tab===1){
    append(grid,...(state.slots||[]).map(slotForm),creating?slotForm({},(state.slots||[]).length):null);
    const restored=deletedBuiltins();
    content.replaceChildren(...[banner,unregistered,adapt,box(el('h2','逻辑槽位'),button(creating?'取消新增':'新增槽位',()=>{creating=!creating;render()},'primary')),grid,
      restored,box(el('h2','档位池顺序')),tiers()].filter(Boolean));
  }else if(tab===2){
    append(grid,...(state.repo_rules||[]).map(rule));
    content.replaceChildren(...[banner,adapt,box(el('h2','本地规则包')),grid.childElementCount?grid:el('p','未加载规则包。规则包保存在 $HFLOW_HOME/rules/。','muted')].filter(Boolean));
  }else if(tab===3){
    content.replaceChildren(banner,adapt,box(el('h2','视觉验证')),uiVerify());
  }
}
render();
</script></body></html>'''



class _ConfigServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, host: str, port: int, config_path: Path | None, rules_home: Path | None):
        self.token = secrets.token_urlsafe(32)
        self.options = {"config_path": _config_file(config_path), "rules_home": rules_home}
        self.last_request = time.monotonic()
        super().__init__((host, port), _ConfigHandler)
        self.origin = f"http://{host}:{self.server_port}"


class _ConfigHandler(BaseHTTPRequestHandler):
    server: _ConfigServer
    timeout = 5

    def log_message(self, *_: Any) -> None:
        pass

    def _send(self, body: Mapping[str, Any] | str, status: int = 200) -> None:
        html = isinstance(body, str)
        data = (body if html else json.dumps(body)).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", ("text/html" if html else "application/json") + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        if html:
            self.send_header("Content-Security-Policy", "default-src 'none'; connect-src 'self'; "
                             "script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                             "base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
        self.end_headers()
        self.wfile.write(data)

    def _error(self, status: int, message: str) -> None:
        self._send({"ok": False, "error": message}, status)

    def _handle(self, *, mutation: bool) -> None:
        hosts = self.headers.get_all("Host") or []
        port = self.server.server_port
        allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}
        if port == 80:
            allowed |= {"127.0.0.1", "localhost"}
        authority = hosts[0].lower() if len(hosts) == 1 else ""
        if authority not in allowed:
            self._error(403, "Loopback Host required")
            return
        origins = self.headers.get_all("Origin")
        if origins not in (None, [f"http://{authority}"]):
            self._error(403, "Origin rejected")
            return
        self.server.last_request = time.monotonic()
        url = urlsplit(self.path)
        if url.scheme or url.netloc:
            raise ValueError("Expected a local request path")
        if mutation:
            if url.path != "/api/config":
                self._error(404, "Not found")
                return
            tokens = self.headers.get_all("X-Hflow-Token") or []
            if len(tokens) != 1 or not secrets.compare_digest(tokens[0].encode(), self.server.token.encode()):
                self._error(403, "Token rejected")
                return
            self._mutate()
        elif url.path in {"/", "/config", "/api/config"}:
            state = get_config_state(**self.server.options)
            if url.path == "/api/config":
                self._send({"ok": True, "state": state})
            else:
                self._send(render_config_html(initial_state=state, api_token=self.server.token))
        else:
            self._error(404, "Not found")

    def _mutate(self) -> None:
        media_types = self.headers.get_all("Content-Type") or []
        if len(media_types) != 1 or self.headers.get_content_type() != "application/json":
            self._error(415, "Expected application/json")
            return
        lengths = self.headers.get_all("Content-Length") or []
        if (len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,10}", lengths[0])
                or self.headers.get_all("Transfer-Encoding")):
            raise ValueError("Invalid Content-Length")
        length = int(lengths[0])
        if length > 65536:
            self._error(413, "Config request is too large")
            return
        raw = self.rfile.read(length)
        if len(raw) != length:
            raise ValueError("Incomplete config request")
        body = json.loads(raw.decode("utf-8"))
        if not isinstance(body, dict) or body.keys() != {"action", "payload"}:
            raise ValueError("Expected an action and payload")
        reply = apply_config_mutation(body["action"], body["payload"], **self.server.options)
        self._send(reply)

    def _dispatch(self, *, mutation: bool) -> None:
        try:
            try:
                self._handle(mutation=mutation)
            except (ValueError, RecursionError) as exc:
                self._error(400, _redact_config_error(str(exc)))
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                return
            except OSError as exc:
                self._error(500, str(exc))
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            pass

    def do_GET(self) -> None:
        self._dispatch(mutation=False)

    def do_POST(self) -> None:
        self._dispatch(mutation=True)


def create_config_server(
    *,
    host: str = "127.0.0.1",
    port: int = 0,
    config_path: Path | None = None,
    rules_home: Path | None = None,
) -> _ConfigServer:
    """Bind the settings editor to IPv4 loopback."""
    if host != "127.0.0.1":
        raise ValueError("Config server must bind to 127.0.0.1")
    return _ConfigServer(host, port, config_path, rules_home)


def serve_config_ui(
    *,
    host: str = "127.0.0.1",
    port: int = 0,
    open_browser: bool = True,
    idle_timeout_secs: int = 0,
    config_path: Path | None = None,
    rules_home: Path | None = None,
) -> int:
    if idle_timeout_secs < 0:
        raise ValueError("Idle timeout cannot be negative")
    with create_config_server(host=host, port=port, config_path=config_path, rules_home=rules_home) as server:
        stop = threading.Event()
        main_thread = threading.current_thread() is threading.main_thread()
        previous = signal.signal(signal.SIGTERM, lambda *_: stop.set()) if main_thread else None
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .1}, daemon=True)
        thread.start()
        try:
            url = server.origin + "/"
            print(url, flush=True)
            if open_browser:
                webbrowser.open(url)
            while not stop.wait(.25 if idle_timeout_secs else None):
                if time.monotonic() - server.last_request >= idle_timeout_secs:
                    break
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
            thread.join()
            if main_thread:
                signal.signal(signal.SIGTERM, previous)
    return 0
