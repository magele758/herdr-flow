"""Copy-on-write workspace hydration for isolated hflow worktrees and review clones.

Wave 0 contract stub — stdlib-only Python 3.10+ for single-file bundling.
Hydrates gitignored dependencies (e.g. monorepo node_modules) and compiled build
artifacts (e.g. dist/, build/, *.tsbuildinfo) using zero-copy CoW clones
(macOS APFS clonefile(2) / Linux cp --reflink=always) with safe fallbacks.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
from typing import Any

HYDRATION_MODES: tuple[str, ...] = ("auto", "cow", "symlink", "copy", "off")
HYDRATION_ENV_VAR = "HFLOW_WORKSPACE_HYDRATION"
HYDRATION_CONFIG_REL = ".hflow/hydrate.json"
DEFAULT_MAX_FALLBACK_COPY_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_FALLBACK_COPY_FILES = 20_000
DEFAULT_MAX_DEPTH = 3


@dataclass(frozen=True)
class HydrationPolicy:
    mode: str = "auto"
    include_deps: bool = True
    include_build_artifacts: bool = True
    extra_includes: tuple[str, ...] = ()
    excludes: tuple[str, ...] = ()
    max_fallback_copy_bytes: int = DEFAULT_MAX_FALLBACK_COPY_BYTES
    max_fallback_copy_files: int = DEFAULT_MAX_FALLBACK_COPY_FILES
    max_depth: int = DEFAULT_MAX_DEPTH
    allow_symlink_fallback: bool = True


@dataclass(frozen=True)
class HydratedItem:
    rel_path: str
    category: str
    strategy: str
    source: str
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "rel_path": self.rel_path,
            "category": self.category,
            "strategy": self.strategy,
            "source": self.source,
            "reason": self.reason,
        }


@dataclass
class HydrationResult:
    mode: str = "auto"
    items: list[HydratedItem] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    elapsed_ms: float = 0.0

    @property
    def cow_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "cow")

    @property
    def copy_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "copy")

    @property
    def symlink_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "symlink")

    @property
    def skipped_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "skipped")

    @property
    def hydrated_paths(self) -> list[str]:
        return [item.rel_path for item in self.items if item.strategy in ("cow", "copy", "symlink")]

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "cow_count": self.cow_count,
            "copy_count": self.copy_count,
            "symlink_count": self.symlink_count,
            "skipped_count": self.skipped_count,
            "hydrated_paths": self.hydrated_paths,
            "items": [item.to_dict() for item in self.items],
            "errors": list(self.errors),
            "elapsed_ms": round(self.elapsed_ms, 2),
        }


def is_forbidden_hydration_path(rel_path: str) -> bool:
    """Return True if a relative path matches the security/runtime denylist."""
    norm = rel_path.replace("\\", "/").strip("/")
    if not norm or norm.startswith("..") or "/../" in f"/{norm}/":
        return True
    parts = [part.lower() for part in norm.split("/") if part]
    for part in parts:
        if part in (".git", ".hflow", ".agent-state") or part == ".env" or part.startswith(".env."):
            return True
    return False


def resolve_hydration_policy(
    repo_root: str | Path,
    *,
    mode: str | None = None,
    include_deps: bool = True,
    include_build_artifacts: bool = True,
) -> HydrationPolicy:
    """Resolve effective hydration policy (explicit mode > env > .hflow/hydrate.json > defaults)."""
    resolved = (mode or os.environ.get(HYDRATION_ENV_VAR) or "auto").strip().lower()
    if resolved not in HYDRATION_MODES:
        raise ValueError(f"Unsupported workspace hydration mode: {resolved!r} (expected one of {HYDRATION_MODES})")
    return HydrationPolicy(
        mode=resolved,
        include_deps=include_deps,
        include_build_artifacts=include_build_artifacts,
    )


def clone_entry_cow(src: Path, dst: Path) -> tuple[bool, str]:
    """Attempt an atomic/zero-copy CoW clone from src to dst. Stub implemented in Wave 1."""
    _ = (src, dst)
    return False, "stub"


def discover_hydratable_paths(
    source_dir: str | Path,
    repo_root: str | Path,
    policy: HydrationPolicy,
) -> list[tuple[Path, str, str]]:
    """Discover gitignored, untracked dependencies and build artifacts safe to hydrate."""
    _ = (source_dir, repo_root, policy)
    return []


def hydrate_workspace(
    source_dir: str | Path,
    dest_dir: str | Path,
    *,
    repo_root: str | Path | None = None,
    policy: HydrationPolicy | None = None,
    mode: str | None = None,
) -> HydrationResult:
    """Hydrate dest_dir from source_dir (with fallback to repo_root) according to policy."""
    root = Path(repo_root) if repo_root is not None else Path(source_dir)
    effective = policy if policy is not None else resolve_hydration_policy(root, mode=mode)
    return HydrationResult(mode=effective.mode)
