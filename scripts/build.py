#!/usr/bin/env python3
"""Build and install the standalone hflow executable using the standard library."""

from __future__ import annotations

import argparse
import ast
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

ROOT = Path(__file__).resolve().parent.parent
MODULES = (
    "__init__",
    "contracts",
    "model_stack",
    "repo_rules",
    "v1_driver",
    "ledger",
    "comms",
    "memory",
    "resources",
    "fleet",
    "qa_closeout",
    "ui_review",
    "ui_verify",
    "prune",
    "graph",
    "viz_auto",
    "viz_tui",
    "config_ui",
    "viz_web",
    "formations",
    "executor",
    "selftest",
    "retro",
    "cli",
)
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
    body = "_BUNDLED_SOURCES = {\n" + "".join(rows) + "}\n" + LOADER
    manifest = {
        "version": constants["HFLOW_VERSION"],
        "schema_version": constants["SCHEMA_VERSION"],
        "git_sha": git_head(),
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "modules": {name: sha256(source) for name, source in sources.items()},
        # Hash the generated source with the manifest line omitted.
        "bundle_source_sha256": sha256((SHEBANG + body).encode("utf-8")),
    }
    bundle = f"{SHEBANG}HFLOW_BUILD_MANIFEST = {manifest!r}\n{body}"
    return bundle.encode("utf-8"), manifest, constants["EXIT_FORBIDDEN"]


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
    parser.add_argument("--skill-dest", type=Path, default=Path("~/.agents/skills/herdr-flow/SKILL.md"))
    parser.add_argument(
        "--rule-dest", type=Path, default=Path("~/.gemini/config/plugins/herdr-flow/rules/AGENTS.md"),
    )
    parser.add_argument("--no-sync-rules", action="store_true")
    parser.add_argument("--mod-dest", type=Path, help="Herdr Flow Mod 安装目录")
    parser.add_argument("--no-install-mod", action="store_true")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    try:
        out = destination(args.out)
        install_bin = destination(args.install_bin) if args.install else None
        backup = install_bin.with_name(f"{install_bin.name}.prev") if install_bin else None
        documents = []
        if install_bin and not args.no_sync_rules:
            documents = [
                (destination(args.skill_dest), (ROOT / "skill" / "SKILL.md").read_bytes()),
                (destination(args.rule_dest), (ROOT / "rules" / "AGENTS.md").read_bytes()),
            ]
        destinations = {out, install_bin} - {None}
        for path in ([backup] if backup else []) + [path for path, _ in documents]:
            if path in destinations:
                raise ValueError(f"overlapping output and install paths: {path}")
            destinations.add(path)

        mod_path = None
        mod_checked = False
        mod_source = ROOT / "mods" / "hflow-graph"
        if args.install and not args.no_install_mod and mod_source.is_dir():
            app_home = Path(os.environ.get("HERDR_APP_HOME") or "~/.config/herdr-app")
            mod_path = destination(args.mod_dest or app_home / "mods" / "hflow-graph")
            for path in {*destinations, mod_source.resolve()}:
                if path.is_relative_to(mod_path) or mod_path.is_relative_to(path):
                    raise ValueError(f"overlapping output and Mod install paths: {mod_path} and {path}")

        bundle, manifest, forbidden_exit = make_bundle()
        with ExitStack() as stack:
            if mod_path is not None:
                staged_mod, mod_checked = stack.enter_context(stage_mod(mod_source, mod_path))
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
            if mod_path is not None:
                install_mod(staged_mod, mod_path)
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
        }))
    else:
        print(f"Built hflow {manifest['version']} at {out}")
        if install_bin:
            print(f"Installed hflow {manifest['version']} at {install_bin}")
        if mod_path:
            print(f"Installed Herdr Flow Mod at {mod_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
