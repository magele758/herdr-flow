#!/usr/bin/env python3
"""Build and install the standalone hflow executable using the standard library."""

from __future__ import annotations

import argparse
import ast
import base64
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
import zlib

ROOT = Path(__file__).resolve().parent.parent
MODULES = (
    "__init__",
    "contracts",
    "executor_manifest",
    "adapt_observer",
    "workspace_hydration",
    "model_stack",
    "adapt_hooks",
    "repo_rules",
    "research_io",
    "research_index",
    "research_ops",
    "research_lifecycle",
    "research",
    "v1_driver",
    "ledger",
    "comms",
    "memory",
    "resources",
    "shadow_sandbox",
    "fleet",
    "sre_bridge",
    "compute_pool",
    "qa_closeout",
    "desktop_e2e",
    "skydive_driver",
    "koto_driver",
    "ui_review",
    "ui_verify",
    "delivery",
    "prune",
    "worktree_gc",
    "agy_discovery",
    "agy_switch",
    "graph",
    "viz_auto",
    "viz_tui",
    "config_ui",
    "viz_web",
    "formations",
    "executor",
    "selftest",
    "retro",
    "evolve_loop",
    "notify_sound",
    "cli",
)
BUNDLED_ASSETS = ("assets/cow-mooing.wav",)
SHEBANG = "#!/usr/bin/env python3\n"
LOADER = '''
import __future__
import json
import sys
from importlib import import_module
from importlib.abc import Loader, MetaPathFinder
from importlib.util import spec_from_loader
from types import ModuleType


class _BundleLoader(MetaPathFinder, Loader):
    def find_spec(self, fullname, path=None, target=None):
        if fullname in _BUNDLED_SOURCES:
            spec = spec_from_loader(
                fullname, self, origin=f"{__file__}:{fullname}",
                is_package=fullname == "hflow",
            )
            spec.has_location = True
            return spec
        return None

    def create_module(self, spec):
        return ModuleType(spec.name)

    def exec_module(self, module):
        if module.__name__ == "hflow":
            module.HFLOW_BUILD_MANIFEST = HFLOW_BUILD_MANIFEST
            module.HFLOW_BUNDLED_ASSETS = _BUNDLED_ASSETS
        flags = 0
        if module.__name__ == "hflow.v1_driver":
            # threading.Lock is a factory on Python 3.10–3.12.
            flags = __future__.annotations.compiler_flag
        code = compile(
            _BUNDLED_SOURCES[module.__name__], module.__file__, "exec", flags=flags, dont_inherit=True,
        )
        exec(code, module.__dict__)


sys.meta_path.insert(0, _BundleLoader())
for _name in _BUNDLED_SOURCES:
    import_module(_name)

if __name__ == "__main__":
    if sys.argv[1:] == ["--build-info"]:
        print(json.dumps(HFLOW_BUILD_MANIFEST))
    else:
        raise SystemExit(import_module("hflow.cli").main())
'''


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def git_head() -> str:
    try:
        result = subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "--verify", "HEAD"],
            capture_output=True, text=True, check=True, timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    return result.stdout.strip()


def make_bundle() -> tuple[bytes, dict, int]:
    sources = {name: (ROOT / "src" / "hflow" / f"{name}.py").read_bytes() for name in MODULES}
    contracts = ast.parse(sources["contracts"])
    constants = {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in contracts.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id in {"HFLOW_VERSION", "SCHEMA_VERSION", "EXIT_FORBIDDEN"}
    }
    rows = []
    for name, source in sources.items():
        fullname = "hflow" if name == "__init__" else f"hflow.{name}"
        rows.append(f"    {fullname!r}: {source!r},\n")
    assets = {rel: (ROOT / "src" / "hflow" / rel).read_bytes() for rel in BUNDLED_ASSETS}
    encoded_assets = {rel: base64.b64encode(zlib.compress(raw, 9)) for rel, raw in assets.items()}
    body = "_BUNDLED_SOURCES = {\n" + "".join(rows) + "}\n" + f"_BUNDLED_ASSETS = {encoded_assets!r}\n" + LOADER
    manifest = {
        "version": constants["HFLOW_VERSION"],
        "schema_version": constants["SCHEMA_VERSION"],
        "git_sha": git_head(),
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "modules": {name: sha256(source) for name, source in sources.items()},
        "assets": {rel: sha256(raw) for rel, raw in assets.items()},
        # Hash the generated source with the manifest line omitted.
        "bundle_source_sha256": sha256((SHEBANG + body).encode("utf-8")),
    }
    bundle = f"{SHEBANG}HFLOW_BUILD_MANIFEST = {manifest!r}\n{body}"
    return bundle.encode("utf-8"), manifest, constants["EXIT_FORBIDDEN"]


PRIMARY_MOD = "hflow-graph"


def bundled_mods() -> list[Path]:
    """Bundled Herdr Mods (dirs with mod.json); hflow-graph first, rest sorted."""
    root = ROOT / "mods"
    if not root.is_dir():
        return []
    found = sorted(p for p in root.iterdir() if (p / "mod.json").is_file())
    return sorted(found, key=lambda p: (p.name != PRIMARY_MOD, p.name))


def destination(value: Path) -> Path:
    path = value.expanduser()
    return path.parent.resolve() / path.name


@contextmanager
def stage_file(path: Path, data: bytes, mode: int):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.name}.", delete=False) as stream:
        staged = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fchmod(stream.fileno(), mode)
            os.fsync(stream.fileno())
            stream.close()
            yield staged
        finally:
            staged.unlink(missing_ok=True)


def install_binary(staged: Path, path: Path, backup: Path) -> None:
    # Serialize the backup and replacement across concurrent installers.
    directory_fd = os.open(path.parent, os.O_RDONLY)
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_EX)
        try:
            with path.open("rb") as previous:
                old_data = previous.read()
                old_mode = stat.S_IMODE(os.fstat(previous.fileno()).st_mode)
        except FileNotFoundError:
            pass
        else:
            with stage_file(backup, old_data, old_mode) as staged_backup:
                os.replace(staged_backup, backup)
        os.replace(staged, path)
    finally:
        os.close(directory_fd)


@contextmanager
def stage_mod(source: Path, path: Path):
    ignore = shutil.ignore_patterns("*.d.ts", "jsconfig.json", ".DS_Store", "__pycache__")
    binary = shutil.which("herdr-app")
    if binary:
        with tempfile.TemporaryDirectory(prefix="hflow-mod-check-") as directory:
            check_dir = Path(directory) / source.name
            shutil.copytree(source, check_dir, ignore=ignore)
            result = subprocess.run(
                [binary, "check", str(check_dir)], cwd=directory, capture_output=True, text=True, timeout=30,
            )
            if result.returncode:
                detail = result.stderr.strip() or result.stdout.strip()
                raise ValueError(f"Herdr Mod check failed (exit {result.returncode}): {detail}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent, prefix=f".{path.name}.") as directory:
        staged = Path(directory) / source.name
        shutil.copytree(source, staged, ignore=ignore)
        yield staged, bool(binary)


def install_mod(staged: Path, path: Path) -> None:
    directory_fd = os.open(path.parent, os.O_RDONLY)
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_EX)
        previous = staged.parent / "previous"
        if path.exists() or path.is_symlink():
            os.replace(path, previous)
        try:
            os.replace(staged, path)
        except OSError:
            if previous.exists() or previous.is_symlink():
                os.replace(previous, path)
            raise
    finally:
        os.close(directory_fd)


def load_hflow_user_config() -> dict:
    """Best-effort read of `$HFLOW_HOME/config.json`."""
    try:
        home = Path(os.environ.get("HFLOW_HOME") or "~/.herdr/hflow").expanduser()
        config = home / "config.json"
        if not config.is_file():
            return {}
        data = json.loads(config.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def sync_remote_nodes(install_bin: Path, *, hosts: list[str] | None = None, timeout_secs: int = 60) -> dict:
    """Run installed `hflow sync-nodes --json` after local verification passes."""
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("HFLOW_WORKER", None)
    cmd = [str(install_bin), "sync-nodes", "--json"]
    clean_hosts = [str(h).strip() for h in (hosts or []) if isinstance(h, str) and str(h).strip()]
    if clean_hosts:
        cmd.extend(["--hosts", *clean_hosts])
    try:
        proc = subprocess.run(cmd, cwd=install_bin.parent, env=env, capture_output=True, text=True, timeout=timeout_secs)
    except (OSError, subprocess.SubprocessError) as exc:
        return {"ran": True, "ok": False, "synced": [], "offline": [], "failed": {"_sync": str(exc)}}
    try:
        payload = json.loads(proc.stdout or "{}")
    except ValueError:
        err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
        return {"ran": True, "ok": False, "synced": [], "offline": [], "failed": {"_sync": err}}
    if not isinstance(payload, dict):
        return {"ran": True, "ok": proc.returncode == 0, "synced": [], "offline": [], "failed": {}}
    synced, offline, failed = [], [], {}
    for host, rec in payload.items():
        if not isinstance(rec, dict):
            continue
        if rec.get("ok"):
            synced.append(host)
        elif str(rec.get("status") or "").lower() == "offline":
            offline.append(host)
        else:
            failed[host] = str(rec.get("error") or rec.get("status") or "failed")
    return {
        "ran": True,
        "ok": len(failed) == 0,
        "synced": synced,
        "offline": offline,
        "failed": failed,
    }


def record_source_repo(root: Path) -> None:
    """Best-effort: remember the local source repo in the user's hflow config."""
    try:
        home = Path(os.environ.get("HFLOW_HOME") or "~/.herdr/hflow").expanduser()
        config = home / "config.json"
        data = json.loads(config.read_text(encoding="utf-8")) if config.is_file() else {}
        if not isinstance(data, dict):
            data = {}
        data["source_repo"] = str(root.resolve())
        home.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", dir=home, prefix=".config.json.", delete=False,
        ) as stream:
            staged = Path(stream.name)
            try:
                json.dump(data, stream, ensure_ascii=False, indent=2)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            except BaseException:
                staged.unlink(missing_ok=True)
                raise
        try:
            os.replace(staged, config)
        except OSError:
            staged.unlink(missing_ok=True)
            raise
    except (OSError, ValueError):
        pass


def verify_bundle(path: Path, version: str, forbidden_exit: int) -> None:
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("HFLOW_WORKER", None)
    for option, expected_exit, expected_output in (
        ("--version", 0, f"hflow {version}"),
        ("--help", 0, "usage:"),
        ("spawn", forbidden_exit, ""),
    ):
        child_env = {**env, "HFLOW_WORKER": "1"} if option == "spawn" else env
        result = subprocess.run(
            [str(path), option], cwd=path.parent, env=child_env,
            capture_output=True, text=True, timeout=15,
        )
        if result.returncode != expected_exit or expected_output not in result.stdout:
            output = result.stderr.strip() or result.stdout.strip()
            raise ValueError(f"verification failed for {option} (exit {result.returncode}): {output}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Build single-file hflow executable")
    parser.add_argument("--out", type=Path, default=ROOT / "dist" / "hflow")
    parser.add_argument("--install", action="store_true")
    parser.add_argument("--install-bin", type=Path, default=Path("~/.local/bin/hflow"))
    parser.add_argument("--skill-dest", type=Path, default=None)
    parser.add_argument(
        "--rule-dest", type=Path, default=Path("~/.gemini/config/plugins/herdr-flow/rules/AGENTS.md"),
    )
    parser.add_argument("--no-sync-rules", action="store_true")
    parser.add_argument("--mod-dest", type=Path, help="Herdr Flow Mod 安装目录")
    parser.add_argument("--no-install-mod", action="store_true")
    parser.add_argument("--verify", action="store_true")
    sync_group = parser.add_mutually_exclusive_group()
    sync_group.add_argument("--sync-nodes", action="store_true", help="本地验证安装通过后自动同步到在线远端节点")
    sync_group.add_argument("--no-sync-nodes", action="store_true", help="跳过安装后的远端节点自动同步")
    parser.add_argument("--sync-hosts", nargs="+", default=None, help="指定自动同步的远端节点列表")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    try:
        out = destination(args.out)
        default_install_bin = destination(Path("~/.local/bin/hflow"))
        install_bin = destination(args.install_bin) if args.install else None
        is_default_install = install_bin is not None and install_bin == default_install_bin
        backup = install_bin.with_name(f"{install_bin.name}.prev") if install_bin else None
        documents = []
        if install_bin and not args.no_sync_rules:
            skill_bytes = (ROOT / "skill" / "SKILL.md").read_bytes()
            primary_skill = destination(args.skill_dest or Path("~/.agents/skills/herdr-flow/SKILL.md"))
            documents = [
                (primary_skill, skill_bytes),
                (destination(args.rule_dest), (ROOT / "rules" / "AGENTS.md").read_bytes()),
            ]
            if args.skill_dest is None:
                gemini_skills_dir = Path("~/.gemini/skills").expanduser()
                if gemini_skills_dir.is_dir():
                    gemini_skill = destination(gemini_skills_dir / "herdr-flow" / "SKILL.md")
                    if gemini_skill != primary_skill:
                        documents.append((gemini_skill, skill_bytes))
        destinations = {out, install_bin} - {None}
        for path in ([backup] if backup else []) + [path for path, _ in documents]:
            if path in destinations:
                raise ValueError(f"overlapping output and install paths: {path}")
            destinations.add(path)

        mod_path = None
        mod_checked = False
        mod_plan: list[tuple[Path, Path]] = []
        if args.install and not args.no_install_mod:
            if args.mod_dest:
                # Backward compatible: an explicit --mod-dest receives only the primary hflow-graph Mod.
                primary = ROOT / "mods" / PRIMARY_MOD
                if primary.is_dir():
                    mod_plan = [(primary, destination(args.mod_dest))]
            else:
                app_home = Path(os.environ.get("HERDR_APP_HOME") or "~/.config/herdr-app")
                mod_plan = [
                    (source, destination(app_home / "mods" / source.name)) for source in bundled_mods()
                ]
            for source, target in mod_plan:
                for path in {*destinations, source.resolve()}:
                    if path.is_relative_to(target) or target.is_relative_to(path):
                        raise ValueError(f"overlapping output and Mod install paths: {target} and {path}")
            for index, (_, target) in enumerate(mod_plan):
                for _, other in mod_plan[index + 1:]:
                    if target == other:
                        raise ValueError(f"overlapping Mod install paths: {target}")
            if mod_plan:
                mod_path = mod_plan[0][1]

        bundle, manifest, forbidden_exit = make_bundle()
        with ExitStack() as stack:
            staged_mods = []
            for source, target in mod_plan:
                staged_mod, checked = stack.enter_context(stage_mod(source, target))
                staged_mods.append((staged_mod, target))
                if target == mod_path:
                    mod_checked = checked
            with stage_file(out, bundle, 0o755) as staged:
                if args.verify:
                    verify_bundle(staged, manifest["version"], forbidden_exit)
                if out == install_bin:
                    install_binary(staged, install_bin, backup)
                else:
                    os.replace(staged, out)
            if install_bin and out != install_bin:
                with stage_file(install_bin, bundle, 0o755) as staged:
                    install_binary(staged, install_bin, backup)
            if install_bin:
                record_source_repo(ROOT)
            for path, contents in documents:
                with stage_file(path, contents, 0o644) as staged:
                    os.replace(staged, path)
            for staged_mod, target in staged_mods:
                install_mod(staged_mod, target)

        user_cfg = load_hflow_user_config() if (install_bin and args.verify) else {}
        should_sync = bool(
            install_bin
            and args.verify
            and not args.no_sync_nodes
            and (args.sync_nodes or (is_default_install and bool(user_cfg.get("auto_sync_nodes", False))))
        )
        sync_summary = None
        if should_sync:
            sync_hosts = args.sync_hosts
            if sync_hosts is None and isinstance(user_cfg.get("auto_sync_hosts"), list):
                sync_hosts = [str(h) for h in user_cfg["auto_sync_hosts"] if isinstance(h, str) and h.strip()]
            sync_summary = sync_remote_nodes(install_bin, hosts=sync_hosts)
    except (OSError, SyntaxError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"build.py: {exc}\n")

    if args.json:
        print(json.dumps({
            "version": manifest["version"],
            "out_path": str(out),
            "size_bytes": len(bundle),
            "sha256": sha256(bundle),
            "git_sha": manifest["git_sha"],
            "installed": args.install,
            "install_path": str(install_bin) if install_bin else None,
            "verified": args.verify,
            "mod_installed": mod_path is not None,
            "mod_path": str(mod_path) if mod_path else None,
            "mod_checked": mod_checked,
            "mods_installed": [str(target) for _, target in mod_plan],
            "sync_nodes": sync_summary,
        }))
    else:
        print(f"Built hflow {manifest['version']} at {out}")
        if install_bin:
            print(f"Installed hflow {manifest['version']} at {install_bin}")
        for _, target in mod_plan:
            print(f"Installed Herdr Flow Mod at {target}")
        if sync_summary is not None:
            synced = ", ".join(sync_summary["synced"]) or "(none)"
            offline = ", ".join(sync_summary["offline"]) or "(none)"
            print(f"Synced remote nodes: ok=[{synced}] offline=[{offline}]")
            if sync_summary["failed"]:
                print(f"Sync failures: {json.dumps(sync_summary['failed'], ensure_ascii=False)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
