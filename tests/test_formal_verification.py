"""L0 tests for the sTLA+ formal verification manifest, harness, skill wiring, and live gate."""

from __future__ import annotations

import ast
import contextlib
import importlib.util
import inspect
import io
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import ModuleType
from typing import Any
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
FORMAL_DIR = ROOT / "formal"
MANIFEST_PATH = FORMAL_DIR / "manifest.json"
FORMAL_CHECK_SCRIPT = ROOT / "scripts" / "formal_check.py"
VERIFY_SKILL_PATH = ROOT / ".agents" / "skills" / "verify-herdr-flow-formal" / "SKILL.md"
GITIGNORE_PATH = ROOT / ".gitignore"
MAKEFILE_PATH = ROOT / "Makefile"

EXPECTED_SYNC_COMMIT = "30473418fea44dfd02b17c93d3723329b3e00dd6"
EXPECTED_MODULES = frozenset({
    "DeliveryGuardrails",
    "DagSpeculativePipeline",
    "WorktreeGcSafety",
    "ComputePoolLease",
})
EXPECTED_MUTATION_COUNTS: dict[str, int] = {
    "DeliveryGuardrails": 4,
    "DagSpeculativePipeline": 6,
    "WorktreeGcSafety": 9,
    "ComputePoolLease": 8,
}
EXPECTED_TOTAL_MUTATIONS = 27
EXPECTED_DAG_AUDIT_MUTATIONS = {
    "drop_sibling_cancel": "EarlyWinCancels",
    "wrong_merge_finish": "MergeTargetMatches",
}

_FORMAL_CHECK_MOD_NAME = "hflow_formal_check_script"

_CFG_SECTION_KEYWORDS = frozenset({
    "SPECIFICATION",
    "INIT",
    "NEXT",
    "INVARIANT",
    "INVARIANTS",
    "PROPERTY",
    "PROPERTIES",
    "CHECK_DEADLOCK",
    "SYMMETRY",
    "CONSTRAINT",
    "CONSTRAINTS",
    "ACTION_CONSTRAINT",
    "ACTION_CONSTRAINTS",
    "VIEW",
    "ALIAS",
    "POSTCONDITION",
    "OVERRIDE",
})


def _load_manifest() -> dict[str, Any]:
    raw = MANIFEST_PATH.read_text(encoding="utf-8")
    data = json.loads(raw)
    assert isinstance(data, dict)
    return data


def _load_formal_check() -> ModuleType:
    cached = sys.modules.get(_FORMAL_CHECK_MOD_NAME)
    if cached is not None:
        return cached
    if not FORMAL_CHECK_SCRIPT.is_file():
        raise FileNotFoundError(f"Formal check runner not found: {FORMAL_CHECK_SCRIPT}")
    spec = importlib.util.spec_from_file_location(_FORMAL_CHECK_MOD_NAME, FORMAL_CHECK_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[_FORMAL_CHECK_MOD_NAME] = mod
    try:
        spec.loader.exec_module(mod)
    except Exception:
        sys.modules.pop(_FORMAL_CHECK_MOD_NAME, None)
        raise
    return mod


def _stla_available() -> bool:
    if not FORMAL_CHECK_SCRIPT.is_file():
        return False
    mod = _load_formal_check()
    return mod.discover_stla() is not None


def _extract_target_names(target: ast.AST) -> set[str]:
    names: set[str] = set()
    if isinstance(target, ast.Name):
        names.add(target.id)
    elif isinstance(target, (ast.Tuple, ast.List)):
        for elt in target.elts:
            names.update(_extract_target_names(elt))
    elif isinstance(target, ast.Starred):
        names.update(_extract_target_names(target.value))
    return names


def _collect_class_members(cls_node: ast.ClassDef, prefix: str) -> set[str]:
    symbols: set[str] = set()

    def _visit_body(stmts: list[ast.stmt]) -> None:
        for stmt in stmts:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                symbols.add(f"{prefix}.{stmt.name}")
                if stmt.name == "__init__":
                    for sub in ast.walk(stmt):
                        if isinstance(sub, ast.Assign):
                            for tgt in sub.targets:
                                if (
                                    isinstance(tgt, ast.Attribute)
                                    and isinstance(tgt.value, ast.Name)
                                    and tgt.value.id == "self"
                                ):
                                    symbols.add(f"{prefix}.{tgt.attr}")
                        elif isinstance(sub, ast.AnnAssign):
                            tgt = sub.target
                            if (
                                isinstance(tgt, ast.Attribute)
                                and isinstance(tgt.value, ast.Name)
                                and tgt.value.id == "self"
                            ):
                                symbols.add(f"{prefix}.{tgt.attr}")
            elif isinstance(stmt, ast.ClassDef):
                nested = f"{prefix}.{stmt.name}"
                symbols.add(nested)
                symbols.update(_collect_class_members(stmt, nested))
            elif isinstance(stmt, ast.Assign):
                for tgt in stmt.targets:
                    for name in _extract_target_names(tgt):
                        symbols.add(f"{prefix}.{name}")
            elif isinstance(stmt, ast.AnnAssign):
                for name in _extract_target_names(stmt.target):
                    symbols.add(f"{prefix}.{name}")
            elif isinstance(stmt, ast.If):
                _visit_body(stmt.body)
                _visit_body(stmt.orelse)
            elif isinstance(stmt, ast.Try):
                _visit_body(stmt.body)
                for handler in stmt.handlers:
                    _visit_body(handler.body)
                _visit_body(stmt.orelse)
                _visit_body(stmt.finalbody)

    _visit_body(cls_node.body)
    return symbols


def _collect_python_symbols(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    symbols: set[str] = set()

    def _visit_module_stmts(stmts: list[ast.stmt]) -> None:
        for stmt in stmts:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                symbols.add(stmt.name)
            elif isinstance(stmt, ast.ClassDef):
                symbols.add(stmt.name)
                symbols.update(_collect_class_members(stmt, stmt.name))
            elif isinstance(stmt, ast.Assign):
                for tgt in stmt.targets:
                    symbols.update(_extract_target_names(tgt))
            elif isinstance(stmt, ast.AnnAssign):
                symbols.update(_extract_target_names(stmt.target))
            elif isinstance(stmt, ast.If):
                _visit_module_stmts(stmt.body)
                _visit_module_stmts(stmt.orelse)
            elif isinstance(stmt, ast.Try):
                _visit_module_stmts(stmt.body)
                for handler in stmt.handlers:
                    _visit_module_stmts(handler.body)
                _visit_module_stmts(stmt.orelse)
                _visit_module_stmts(stmt.finalbody)
            elif isinstance(stmt, ast.With):
                _visit_module_stmts(stmt.body)

    _visit_module_stmts(tree.body)
    return symbols


def _parse_cfg_constants(cfg_text: str) -> dict[str, str]:
    """Parse CONSTANT / CONSTANTS assignments from a TLC .cfg string."""
    constants: dict[str, str] = {}
    in_constants = False
    for raw_line in cfg_text.splitlines():
        line = re.sub(r"\\\*.*$", "", raw_line).strip()
        if not line:
            continue
        head = line.split(None, 1)[0]
        if head in ("CONSTANT", "CONSTANTS"):
            in_constants = True
            rest = line[len(head):].strip()
            if rest and "=" in rest:
                key, val = rest.split("=", 1)
                constants[key.strip()] = val.strip()
            continue
        if head in _CFG_SECTION_KEYWORDS:
            in_constants = False
            continue
        if in_constants and "=" in line:
            key, val = line.split("=", 1)
            constants[key.strip()] = val.strip()
    return constants


def _call_check_mutation_output(
    mod: ModuleType,
    *,
    rc: int,
    expected_rc: int,
    expected_property: str,
    output: str,
) -> tuple[bool, str]:
    fn = mod.check_mutation_output
    sig = inspect.signature(fn)
    params = list(sig.parameters.values())
    values_by_alias: dict[str, Any] = {
        "rc": rc,
        "returncode": rc,
        "actual_rc": rc,
        "exit_code": rc,
        "expected_rc": expected_rc,
        "want_rc": expected_rc,
        "expected_property": expected_property,
        "property_name": expected_property,
        "expected_prop": expected_property,
        "prop": expected_property,
        "output": output,
        "combined_output": output,
        "tlc_output": output,
        "text": output,
        "stdout": output,
        "stderr": "",
    }
    pos_args: list[Any] = []
    kw_args: dict[str, Any] = {}
    for p in params:
        if p.name in values_by_alias:
            val = values_by_alias[p.name]
            if p.kind == inspect.Parameter.POSITIONAL_ONLY:
                pos_args.append(val)
            else:
                kw_args[p.name] = val
        elif p.default is inspect.Parameter.empty:
            raise AssertionError(
                f"Unrecognized required parameter {p.name!r} in check_mutation_output{sig}"
            )
    result = fn(*pos_args, **kw_args)
    return result


def _call_select_specs(
    mod: ModuleType,
    manifest: dict[str, Any],
    requested: list[str] | None,
) -> list[dict[str, Any]]:
    fn = mod.select_specs
    sig = inspect.signature(fn)
    params = list(sig.parameters.values())
    assert len(params) >= 2, f"Expected at least 2 parameters for select_specs, got {sig}"
    first = params[0]
    ann = str(first.annotation).lower() if first.annotation is not inspect.Parameter.empty else ""
    if "manifest" in first.name.lower() or "dict" in ann or "mapping" in ann:
        first_arg: Any = manifest
    elif "spec" in first.name.lower() or "list" in ann or "sequence" in ann:
        first_arg = manifest["specs"]
    else:
        first_arg = manifest
    return fn(first_arg, requested)


def _classification_label(value: Any) -> str:
    if isinstance(value, str):
        return value.strip().lower()
    if isinstance(value, tuple) and value and isinstance(value[0], str):
        return value[0].strip().lower()
    if isinstance(value, dict):
        for key in ("kind", "label", "status", "code", "name"):
            if isinstance(value.get(key), str) and value[key].strip():
                return value[key].strip().lower()
    raise AssertionError(f"Unexpected classification return value: {value!r}")


class FormalManifestAndWiringTests(unittest.TestCase):
    """Static L0 checks that always run without requiring stla."""

    def test_manifest_schema_specs_and_mutations(self) -> None:
        self.assertTrue(MANIFEST_PATH.is_file(), f"Missing manifest: {MANIFEST_PATH}")
        manifest = _load_manifest()

        self.assertIs(type(manifest.get("schema_version")), int)
        self.assertEqual(manifest["schema_version"], 1)

        sync_commit = manifest.get("sync_commit")
        self.assertIsInstance(sync_commit, str)
        self.assertTrue(sync_commit)
        self.assertRegex(sync_commit, r"^[0-9a-f]{40}$")
        self.assertEqual(sync_commit, EXPECTED_SYNC_COMMIT)

        tool = manifest.get("tool")
        self.assertIsInstance(tool, dict)
        self.assertEqual(tool.get("binary"), "stla")
        self.assertIsInstance(tool.get("min_tlc_release"), str)
        self.assertTrue(tool["min_tlc_release"].strip())

        specs = manifest.get("specs")
        self.assertIsInstance(specs, list)
        self.assertEqual(len(specs), 4)

        spec_ids: list[str] = []
        spec_modules: list[str] = []
        mutation_counts: dict[str, int] = {}

        for spec in specs:
            self.assertIsInstance(spec, dict)
            for field in ("id", "module", "tla", "cfg", "view", "summary", "promise", "harm"):
                val = spec.get(field)
                self.assertIsInstance(val, str, f"Spec {spec.get('id')} field {field} must be str")
                self.assertTrue(val.strip(), f"Spec {spec.get('id')} field {field} must be non-empty")

            spec_id = spec["id"]
            module = spec["module"]
            spec_ids.append(spec_id)
            spec_modules.append(module)

            with self.subTest(spec=module):
                tla_path = ROOT / spec["tla"]
                cfg_path = ROOT / spec["cfg"]
                view_path = ROOT / spec["view"]
                self.assertTrue(tla_path.is_file(), f"Missing TLA file: {tla_path}")
                self.assertTrue(cfg_path.is_file(), f"Missing CFG file: {cfg_path}")
                self.assertTrue(view_path.is_file(), f"Missing view file: {view_path}")

                for list_field in (
                    "covered_files",
                    "bounds",
                    "exclusions",
                    "cases",
                    "mutations",
                    "known_findings",
                ):
                    items = spec.get(list_field)
                    self.assertIsInstance(items, list, f"{module}.{list_field} must be a list")
                    self.assertGreater(len(items), 0, f"{module}.{list_field} must be non-empty")

                tla_text = tla_path.read_text(encoding="utf-8")
                cfg_text = cfg_path.read_text(encoding="utf-8")
                cfg_defaults = _parse_cfg_constants(cfg_text)

                case_ids: list[str] = []
                effective_cases: list[tuple[str, dict[str, str]]] = []
                for case in spec["cases"]:
                    self.assertIsInstance(case, dict)
                    self.assertIsInstance(case.get("id"), str)
                    self.assertTrue(case["id"].strip())
                    self.assertIsInstance(case.get("constants"), dict)
                    for ck, cv in case["constants"].items():
                        self.assertIsInstance(ck, str)
                        self.assertIsInstance(cv, str)
                    self.assertIsInstance(case.get("description"), str)
                    self.assertTrue(case["description"].strip())
                    case_ids.append(case["id"])
                    effective_cases.append((case["id"], {**cfg_defaults, **case["constants"]}))
                self.assertEqual(len(case_ids), len(set(case_ids)), f"Duplicate case IDs in {module}")

                if module == "DagSpeculativePipeline":
                    wt_qg = [
                        cid for cid, consts in effective_cases
                        if consts.get("Isolation") == '"worktree"'
                        and consts.get("RepairMode") == '"quality_gated"'
                    ]
                    wt_boa = [
                        cid for cid, consts in effective_cases
                        if consts.get("Isolation") == '"worktree"'
                        and consts.get("RepairMode") == '"best_of_all"'
                    ]
                    shared = [
                        cid for cid, consts in effective_cases
                        if consts.get("Isolation") == '"shared"'
                    ]
                    self.assertTrue(wt_qg, "DagSpeculativePipeline missing worktree+quality_gated case")
                    self.assertTrue(wt_boa, "DagSpeculativePipeline missing worktree+best_of_all case")
                    self.assertTrue(shared, "DagSpeculativePipeline missing shared isolation case")
                    self.assertEqual(
                        len({wt_qg[0], wt_boa[0], shared[0]}),
                        3,
                        "DagSpeculativePipeline required baseline combinations must be distinct cases",
                    )

                mut_ids: list[str] = []
                for mut in spec["mutations"]:
                    self.assertIsInstance(mut, dict)
                    self.assertIsInstance(mut.get("id"), str)
                    self.assertTrue(mut["id"].strip())
                    mut_ids.append(mut["id"])

                    consts = mut.get("constants")
                    self.assertIsInstance(consts, dict)
                    self.assertGreater(len(consts), 0, f"Mutation {mut['id']} constants must be non-empty")
                    for mk, mv in consts.items():
                        self.assertIsInstance(mk, str)
                        self.assertTrue(mk.strip())
                        self.assertIsInstance(mv, str)
                        self.assertTrue(mv.strip())

                    exp_rc = mut.get("expected_rc")
                    self.assertIs(type(exp_rc), int)
                    self.assertIn(exp_rc, (12, 13), f"Mutation {mut['id']} expected_rc must be 12 or 13")

                    prop = mut.get("expected_property")
                    self.assertIsInstance(prop, str)
                    self.assertTrue(prop.strip())
                    self.assertRegex(
                        tla_text,
                        rf"(?m)^\s*{re.escape(prop)}\s*==",
                        f"Mutation {mut['id']} expected_property {prop!r} not defined in {spec['tla']}",
                    )

                    desc = mut.get("description")
                    self.assertIsInstance(desc, str)
                    self.assertTrue(desc.strip())

                self.assertEqual(len(mut_ids), len(set(mut_ids)), f"Duplicate mutation IDs in {module}")
                mutation_counts[module] = len(mut_ids)

                if module == "DagSpeculativePipeline":
                    mutations = {mutation["id"]: mutation for mutation in spec["mutations"]}
                    for mut_id, invariant in EXPECTED_DAG_AUDIT_MUTATIONS.items():
                        self.assertIn(mut_id, mutations)
                        self.assertEqual(mutations[mut_id]["expected_rc"], 12)
                        self.assertEqual(mutations[mut_id]["expected_property"], invariant)

                finding_ids: list[str] = []
                for finding in spec["known_findings"]:
                    self.assertIsInstance(finding, dict)
                    for fkey in ("id", "title", "status", "description"):
                        fval = finding.get(fkey)
                        self.assertIsInstance(fval, str, f"{module} finding missing string {fkey}")
                        self.assertTrue(fval.strip(), f"{module} finding empty {fkey}")
                    finding_ids.append(finding["id"])
                    locs = finding.get("locations")
                    self.assertIsInstance(locs, list)
                    self.assertGreater(len(locs), 0, f"{module} finding {finding['id']} has empty locations")
                    for loc in locs:
                        self.assertIsInstance(loc, str)
                        self.assertTrue(loc.strip())
                self.assertEqual(
                    len(finding_ids),
                    len(set(finding_ids)),
                    f"Duplicate known_findings IDs in {module}",
                )

        self.assertEqual(len(spec_ids), len(set(spec_ids)), "Duplicate spec IDs in manifest.json")
        self.assertEqual(len(spec_modules), len(set(spec_modules)), "Duplicate spec modules in manifest.json")
        self.assertEqual(set(spec_modules), EXPECTED_MODULES)
        self.assertEqual(mutation_counts, EXPECTED_MUTATION_COUNTS)
        self.assertEqual(sum(mutation_counts.values()), EXPECTED_TOTAL_MUTATIONS)

    def test_covered_python_symbols_exist_in_source(self) -> None:
        manifest = _load_manifest()
        symbol_cache: dict[Path, set[str]] = {}

        for spec in manifest["specs"]:
            module = spec["module"]
            for entry in spec["covered_files"]:
                self.assertIsInstance(entry, dict)
                rel_path = entry.get("path")
                symbols = entry.get("symbols")
                self.assertIsInstance(rel_path, str)
                self.assertTrue(
                    rel_path.startswith("src/hflow/"),
                    f"{module} covered file must live under src/hflow/: {rel_path!r}",
                )
                self.assertIsInstance(symbols, list)
                self.assertGreater(len(symbols), 0, f"{module} covered file {rel_path} has empty symbols")

                full_path = ROOT / rel_path
                self.assertTrue(full_path.is_file(), f"Covered source file missing: {rel_path}")
                if full_path not in symbol_cache:
                    symbol_cache[full_path] = _collect_python_symbols(full_path)
                defined = symbol_cache[full_path]

                for sym in symbols:
                    with self.subTest(spec=module, path=rel_path, symbol=sym):
                        self.assertIsInstance(sym, str)
                        self.assertTrue(sym.strip())
                        self.assertIn(
                            sym,
                            defined,
                            f"Symbol {sym!r} referenced by {module} was not found in {rel_path}",
                        )

    def test_verify_skill_markdown_contract(self) -> None:
        manifest = _load_manifest()
        self.assertTrue(VERIFY_SKILL_PATH.is_file(), f"Missing verify skill: {VERIFY_SKILL_PATH}")
        text = VERIFY_SKILL_PATH.read_text(encoding="utf-8")

        fm_match = re.match(r"^---\r?\n(.*?)\r?\n---(?:\r?\n|$)", text, re.DOTALL)
        self.assertIsNotNone(fm_match, "verify-herdr-flow-formal/SKILL.md must start with YAML frontmatter")
        frontmatter = fm_match.group(1)
        self.assertRegex(
            frontmatter,
            r"(?m)^name:\s*[\"']?verify-herdr-flow-formal[\"']?\s*$",
            "Frontmatter missing name: verify-herdr-flow-formal",
        )
        self.assertRegex(
            frontmatter,
            r"(?m)^description:\s*(?:\S|\r?\n[ \t]+\S)",
            "Frontmatter missing non-empty description:",
        )

        self.assertIn(
            manifest["sync_commit"],
            text,
            "SKILL.md must reference manifest sync_commit",
        )
        self.assertIn("/statechart", text, "SKILL.md must reference /statechart by name")
        self.assertNotIn(
            "/skills/statechart",
            text,
            "SKILL.md must not hardcode internal /skills/statechart path",
        )
        self.assertNotRegex(
            text,
            r"~/\.(?:agents|claude|codex|gemini|cursor|config)/",
            "SKILL.md must not copy internal home dot-directory skill paths",
        )
        self.assertNotRegex(
            text,
            r"~/[^\s]*statechart",
            "SKILL.md must not copy internal statechart paths under ~/",
        )
        self.assertIn(
            "/maintain-formal-verification-skill",
            text,
            "SKILL.md must reference /maintain-formal-verification-skill",
        )
        findings_match = re.search(r"(?im)^#{1,4}\s+.*known\s+.*findings\b.*$", text)
        self.assertIsNotNone(findings_match, "SKILL.md must include a Known Findings section")
        trailing = text[findings_match.end():].strip()
        self.assertTrue(trailing, "Known Findings section in SKILL.md must not be empty")

    def test_gitignore_and_makefile_wiring(self) -> None:
        self.assertTrue(GITIGNORE_PATH.is_file())
        gitignore_entries = {
            line.strip()
            for line in GITIGNORE_PATH.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")
        }
        for required in (
            "formal/states/",
            "formal/*.dump",
            "formal/*_TTrace_*",
            "*.jar",
            "*.class",
            "metadir/",
        ):
            self.assertIn(required, gitignore_entries, f".gitignore missing {required!r}")

        self.assertTrue(MAKEFILE_PATH.is_file())
        makefile_text = MAKEFILE_PATH.read_text(encoding="utf-8")
        phony_targets: set[str] = set()
        for match in re.finditer(r"^\.PHONY\s*:\s*(.+)$", makefile_text, re.MULTILINE):
            phony_targets.update(match.group(1).split())
        self.assertIn("test-formal", phony_targets, "Makefile .PHONY missing test-formal")

        target_match = re.search(
            r"^test-formal\s*:[^\n]*\n((?:\t[^\n]*\n?)+)",
            makefile_text,
            re.MULTILINE,
        )
        self.assertIsNotNone(target_match, "Makefile missing test-formal target recipe")
        recipe = target_match.group(1)
        self.assertIn("scripts/formal_check.py", recipe)
        self.assertIn("--require-stla", recipe)

    def test_formal_check_script_ast_stdlib_and_subprocess_hygiene(self) -> None:
        self.assertTrue(FORMAL_CHECK_SCRIPT.is_file(), f"Missing script: {FORMAL_CHECK_SCRIPT}")
        source = FORMAL_CHECK_SCRIPT.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(FORMAL_CHECK_SCRIPT))

        allowed_top = set(sys.stdlib_module_names) | {"__future__", "tomllib"}
        non_stdlib: list[str] = []
        subproc_mod_aliases: set[str] = {"subprocess"}
        direct_subproc_fns: dict[str, str] = {}

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    if top not in allowed_top:
                        non_stdlib.append(f"line {node.lineno}: import {alias.name}")
                    if alias.name == "subprocess":
                        subproc_mod_aliases.add(alias.asname or alias.name)
            elif isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    non_stdlib.append(f"line {node.lineno}: relative import")
                    continue
                if node.module:
                    top = node.module.split(".", 1)[0]
                    if top not in allowed_top:
                        non_stdlib.append(f"line {node.lineno}: from {node.module} import ...")
                    if node.module == "subprocess":
                        for alias in node.names:
                            if alias.name in ("run", "Popen", "check_output", "check_call"):
                                direct_subproc_fns[alias.asname or alias.name] = alias.name

        self.assertEqual(non_stdlib, [], f"Non-stdlib imports in scripts/formal_check.py: {non_stdlib}")

        subproc_calls = 0
        violations: list[str] = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            call_kind: str | None = None
            fn = node.func
            if (
                isinstance(fn, ast.Attribute)
                and fn.attr in ("run", "Popen", "check_output", "check_call")
                and isinstance(fn.value, ast.Name)
                and fn.value.id in subproc_mod_aliases
            ):
                call_kind = fn.attr
            elif isinstance(fn, ast.Name) and fn.id in direct_subproc_fns:
                call_kind = direct_subproc_fns[fn.id]

            if call_kind is None:
                continue
            subproc_calls += 1
            kw_names = {kw.arg for kw in node.keywords}
            if not (kw_names & {"stdin", "input"}):
                violations.append(f"line {node.lineno}: subprocess.{call_kind} missing stdin=/input=")
            if call_kind != "Popen" and "timeout" not in kw_names:
                violations.append(f"line {node.lineno}: subprocess.{call_kind} missing timeout=")

        self.assertGreaterEqual(subproc_calls, 1, "Expected at least one subprocess call in scripts/formal_check.py")
        self.assertEqual(violations, [], f"Subprocess hygiene violations: {violations}")


class FormalCheckRunnerUnitTests(unittest.TestCase):
    """Pure unit tests for scripts/formal_check.py that always run without stla."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.formal_check = _load_formal_check()

    def test_exit_code_classification(self) -> None:
        tlc_codes = (0, 11, 12, 13, 150, 151, 99)
        tlc_labels = {
            rc: _classification_label(self.formal_check.classify_tlc_exit_code(rc))
            for rc in tlc_codes
        }
        for rc, label in tlc_labels.items():
            self.assertTrue(label, f"Empty TLC classification for rc={rc}")
        self.assertEqual(
            len(set(tlc_labels.values())),
            len(tlc_codes),
            f"Expected distinct TLC classifications for {tlc_codes}, got {tlc_labels}",
        )
        self.assertTrue(any(tok in tlc_labels[0] for tok in ("ok", "pass", "success")), tlc_labels[0])
        self.assertIn("deadlock", tlc_labels[11])
        self.assertTrue(any(tok in tlc_labels[12] for tok in ("invariant", "safety")), tlc_labels[12])
        self.assertTrue(any(tok in tlc_labels[13] for tok in ("temporal", "liveness", "property")), tlc_labels[13])
        self.assertTrue(any(tok in tlc_labels[150] for tok in ("parse", "syntax", "semantic")), tlc_labels[150])
        self.assertTrue(any(tok in tlc_labels[151] for tok in ("config", "cfg")), tlc_labels[151])
        self.assertTrue(
            any(tok in tlc_labels[99] for tok in ("unknown", "error", "unexpected", "other", "99")),
            tlc_labels[99],
        )

        sany_codes = (0, 255, 2)
        sany_labels = {
            rc: _classification_label(self.formal_check.classify_sany_exit_code(rc))
            for rc in sany_codes
        }
        for rc, label in sany_labels.items():
            self.assertTrue(label, f"Empty SANY classification for rc={rc}")
        self.assertEqual(
            len(set(sany_labels.values())),
            len(sany_codes),
            f"Expected distinct SANY classifications for {sany_codes}, got {sany_labels}",
        )
        self.assertTrue(any(tok in sany_labels[0] for tok in ("ok", "pass", "success")), sany_labels[0])
        self.assertTrue(
            any(tok in sany_labels[255] for tok in ("parse", "syntax", "semantic", "error", "fail")),
            sany_labels[255],
        )

    def test_render_cfg_with_constants(self) -> None:
        single_cfg = (
            'SPECIFICATION Spec\n'
            'CONSTANT Mutation = "none"\n'
            'INVARIANTS LockSafe CancelSafe\n'
            'PROPERTIES Released Reconciled\n'
            'CHECK_DEADLOCK FALSE\n'
        )
        rendered_single = self.formal_check.render_cfg_with_constants(
            single_cfg,
            {"Mutation": '"purge"'},
        )
        self.assertEqual(_parse_cfg_constants(rendered_single), {"Mutation": '"purge"'})
        self.assertNotIn('"none"', rendered_single)
        for line in (
            "SPECIFICATION Spec",
            "INVARIANTS LockSafe CancelSafe",
            "PROPERTIES Released Reconciled",
            "CHECK_DEADLOCK FALSE",
        ):
            self.assertIn(line, rendered_single)

        multi_cfg = (
            'CONSTANTS\n'
            '  Isolation = "worktree"\n'
            '  RepairMode = "quality_gated"\n'
            '  Mutation = "none"\n'
            '\n'
            'SPECIFICATION Spec\n'
            '\n'
            'INVARIANTS\n'
            '  TypeOK\n'
            '  StartRespectsDeps\n'
            '\n'
            'PROPERTIES\n'
            '  EventuallySettled\n'
            '\n'
            'CHECK_DEADLOCK FALSE\n'
        )
        rendered_multi = self.formal_check.render_cfg_with_constants(
            multi_cfg,
            {"Isolation": '"shared"', "Mutation": '"no_claim_check"'},
        )
        self.assertEqual(
            _parse_cfg_constants(rendered_multi),
            {
                "Isolation": '"shared"',
                "RepairMode": '"quality_gated"',
                "Mutation": '"no_claim_check"',
            },
        )
        self.assertNotIn('"worktree"', rendered_multi)
        self.assertNotIn('"none"', rendered_multi)
        for snippet in (
            "SPECIFICATION Spec",
            "INVARIANTS",
            "TypeOK",
            "StartRespectsDeps",
            "PROPERTIES",
            "EventuallySettled",
            "CHECK_DEADLOCK FALSE",
        ):
            self.assertIn(snippet, rendered_multi)

        rendered_appended = self.formal_check.render_cfg_with_constants(
            single_cfg,
            {"Mutation": '"purge"', "ExtraBound": "3"},
        )
        self.assertEqual(
            _parse_cfg_constants(rendered_appended),
            {"Mutation": '"purge"', "ExtraBound": "3"},
        )
        for line in (
            "SPECIFICATION Spec",
            "INVARIANTS LockSafe CancelSafe",
            "PROPERTIES Released Reconciled",
            "CHECK_DEADLOCK FALSE",
        ):
            self.assertIn(line, rendered_appended)

    def test_check_mutation_output(self) -> None:
        cases = [
            (
                "invariant_caught",
                12,
                12,
                "ReleaseDecision",
                "TLC2 Version 2.20\nError: Invariant ReleaseDecision is violated.\nState 1: ...\n",
                True,
            ),
            (
                "temporal_caught",
                13,
                13,
                "DeliveryProgress",
                "TLC2 Version 2.20\nError: Temporal property DeliveryProgress was violated.\n",
                True,
            ),
            (
                "false_pass_rc0",
                0,
                12,
                "ReleaseDecision",
                "Model checking completed. No error has been found.\n",
                False,
            ),
            (
                "parse_error_rc150",
                150,
                12,
                "ReleaseDecision",
                "Error: Parsing error near ReleaseDecision.\n",
                False,
            ),
            (
                "config_error_rc151",
                151,
                12,
                "ReleaseDecision",
                "Error: Config error while loading ReleaseDecision.\n",
                False,
            ),
            (
                "wrong_property_name",
                12,
                12,
                "ReleaseDecision",
                "Error: Invariant QaEvidence is violated.\n",
                False,
            ),
            (
                "property_only_in_unrelated_prose_with_other_error",
                12,
                12,
                "ReleaseDecision",
                "Evaluating ReleaseDecision in baseline notes.\nError: Invariant QaEvidence is violated.\n",
                False,
            ),
            (
                "property_only_in_unrelated_prose_no_violation_line",
                12,
                12,
                "ReleaseDecision",
                "Info: checked ReleaseDecision earlier without violation header.\n",
                False,
            ),
            (
                "wrong_exit_code_for_temporal",
                12,
                13,
                "DeliveryProgress",
                "Error: Temporal property DeliveryProgress was violated.\n",
                False,
            ),
        ]
        for name, rc, expected_rc, expected_prop, output, want_ok in cases:
            with self.subTest(case=name):
                res = _call_check_mutation_output(
                    self.formal_check,
                    rc=rc,
                    expected_rc=expected_rc,
                    expected_property=expected_prop,
                    output=output,
                )
                self.assertIsInstance(res, tuple)
                self.assertEqual(len(res), 2)
                caught, detail = res
                self.assertIs(caught, want_ok, f"Unexpected result for {name}: {res!r}")
                self.assertIsInstance(detail, str)
                self.assertTrue(detail.strip())

    def test_missing_stla_skip_vs_require(self) -> None:
        missing_bin = "/nonexistent-dir/missing-stla"

        rc_skip, report_skip = self.formal_check.run_checks(
            require_stla=False,
            stla_bin=missing_bin,
        )
        self.assertEqual(rc_skip, 0)
        self.assertIsInstance(report_skip, dict)
        self.assertIs(report_skip.get("ok"), True)
        self.assertEqual(report_skip.get("status"), "skipped_no_stla")

        rc_req, report_req = self.formal_check.run_checks(
            require_stla=True,
            stla_bin=missing_bin,
        )
        self.assertEqual(rc_req, 1)
        self.assertIsInstance(report_req, dict)
        self.assertIs(report_req.get("ok"), False)
        self.assertEqual(report_req.get("status"), "missing_stla")

        out_skip = io.StringIO()
        with contextlib.redirect_stdout(out_skip):
            cli_rc_skip = self.formal_check.main(["--stla-bin", missing_bin, "--json"])
        self.assertEqual(cli_rc_skip, 0)
        cli_payload_skip = json.loads(out_skip.getvalue())
        self.assertIs(cli_payload_skip.get("ok"), True)
        self.assertEqual(cli_payload_skip.get("status"), "skipped_no_stla")

        out_req = io.StringIO()
        with contextlib.redirect_stdout(out_req):
            cli_rc_req = self.formal_check.main(["--stla-bin", missing_bin, "--require-stla", "--json"])
        self.assertEqual(cli_rc_req, 1)
        cli_payload_req = json.loads(out_req.getvalue())
        self.assertIs(cli_payload_req.get("ok"), False)
        self.assertEqual(cli_payload_req.get("status"), "missing_stla")

    def test_list_mode_and_unknown_spec(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = self.formal_check.main(["--list", "--json"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload.get("status"), "listed")
        listed_specs = payload.get("specs")
        self.assertIsInstance(listed_specs, list)
        self.assertEqual(len(listed_specs), 4)
        self.assertEqual({s["module"] for s in listed_specs}, EXPECTED_MODULES)

        manifest = _load_manifest()
        by_id = _call_select_specs(self.formal_check, manifest, ["delivery-guardrails"])
        self.assertEqual(len(by_id), 1)
        self.assertEqual(by_id[0]["module"], "DeliveryGuardrails")

        by_module = _call_select_specs(self.formal_check, manifest, ["DeliveryGuardrails"])
        self.assertEqual(len(by_module), 1)
        self.assertEqual(by_module[0]["module"], "DeliveryGuardrails")

        with self.assertRaises(ValueError):
            _call_select_specs(self.formal_check, manifest, ["nonexistent-spec"])

    def test_empty_manifest_is_invalid_regardless_of_stla_requirement(self) -> None:
        with TemporaryDirectory(prefix="hflow-formal-unit-") as tmpdir:
            fixture_dir = Path(tmpdir)
            manifest = fixture_dir / "manifest.json"
            manifest.write_text('{"specs": []}', encoding="utf-8")
            stla = fixture_dir / "stla"
            stla.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            stla.chmod(0o755)

            for executable in (stla, fixture_dir / "missing-stla"):
                for flags in ([], ["--require-stla"], ["--list"]):
                    with self.subTest(executable=executable.name, flags=flags):
                        out = io.StringIO()
                        with contextlib.redirect_stdout(out):
                            rc = self.formal_check.main([
                                "--manifest", str(manifest), "--stla-bin", str(executable),
                                "--json", *flags,
                            ])
                        report = json.loads(out.getvalue())
                        self.assertNotEqual(rc, 0)
                        self.assertIs(report["ok"], False)
                        self.assertEqual(report["status"], "invalid_manifest")

    def test_relative_path_stla_survives_spec_working_directory(self) -> None:
        with TemporaryDirectory(prefix="hflow-formal-unit-") as tmpdir:
            fixture_dir = Path(tmpdir)
            stla = fixture_dir / "bin" / "stla"
            stla.parent.mkdir()
            stla.write_text(
                '#!/bin/sh\n'
                'case "$1" in\n'
                '  -version) printf "%s\\n" "test stla" ;;\n'
                '  sany|tlc) test -f RelativePath.tla ;;\n'
                '  *) exit 2 ;;\n'
                'esac\n',
                encoding="utf-8",
            )
            stla.chmod(0o755)

            spec_dir = fixture_dir / "formal"
            spec_dir.mkdir()
            tla = spec_dir / "RelativePath.tla"
            cfg = spec_dir / "RelativePath.cfg"
            tla.touch()
            cfg.touch()
            manifest = fixture_dir / "manifest.json"
            manifest.write_text(json.dumps({"specs": [{
                "id": "relative-path",
                "module": "RelativePath",
                "tla": str(tla),
                "cfg": str(cfg),
            }]}), encoding="utf-8")

            proc = subprocess.run(
                [sys.executable, str(FORMAL_CHECK_SCRIPT), "--manifest", str(manifest),
                 "--require-stla", "--json"],
                cwd=fixture_dir,
                env={"PATH": "bin"},
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            report = json.loads(proc.stdout)
            self.assertEqual(report["stla_bin"], str(stla.resolve()))
            self.assertEqual(report["stla_version"], "test stla")
            self.assertEqual(report["summary"]["sany_passed"], 1)
            self.assertEqual(report["summary"]["baselines_passed"], 1)

    def test_mocked_mutation_runner_catches_missed_mutation(self) -> None:
        manifest = _load_manifest()
        specs_by_module = {s["module"]: s for s in manifest["specs"]}

        with TemporaryDirectory(prefix="hflow-formal-unit-") as tmpdir:
            dummy_stla = Path(tmpdir) / "fake-stla"
            dummy_stla.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            dummy_stla.chmod(0o755)

            for fault_mode in ("all_caught", "false_pass", "wrong_property"):
                with self.subTest(fault_mode=fault_mode):
                    injected_fault = False

                    def _make_proc(
                        argv: list[str],
                        rc: int,
                        stdout_text: str,
                        stderr_text: str,
                        run_kwargs: dict[str, Any],
                    ) -> subprocess.CompletedProcess[Any]:
                        want_text = bool(
                            run_kwargs.get("text")
                            or run_kwargs.get("universal_newlines")
                            or run_kwargs.get("encoding")
                        )
                        if want_text:
                            return subprocess.CompletedProcess(argv, rc, stdout=stdout_text, stderr=stderr_text)
                        return subprocess.CompletedProcess(
                            argv,
                            rc,
                            stdout=stdout_text.encode("utf-8"),
                            stderr=stderr_text.encode("utf-8"),
                        )

                    def fake_run(cmd: Any, *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[Any]:
                        nonlocal injected_fault
                        self.assertTrue(
                            kwargs.get("stdin") is subprocess.DEVNULL or "input" in kwargs,
                            "subprocess.run must bind stdin=subprocess.DEVNULL or input=",
                        )
                        self.assertIsNotNone(kwargs.get("timeout"), "subprocess.run must pass timeout=")

                        argv = [str(part) for part in cmd]
                        if any(flag in ("-version", "--version") for flag in argv):
                            return _make_proc(
                                argv,
                                0,
                                "",
                                "sTLA+ 21.0.13\nRelease 1.43.0\nTLC 2026.12.16\n",
                                kwargs,
                            )
                        if "sany" in argv:
                            return _make_proc(
                                argv,
                                0,
                                "Parsing file ...\nSemantic processing of module ...\n",
                                "",
                                kwargs,
                            )
                        if "tlc" in argv:
                            cfg_path: Path | None = None
                            for idx, tok in enumerate(argv):
                                if tok == "-config" and idx + 1 < len(argv):
                                    cfg_path = Path(argv[idx + 1])
                                    break
                                if tok.startswith("-config="):
                                    cfg_path = Path(tok.split("=", 1)[1])
                                    break
                            self.assertIsNotNone(cfg_path, f"Missing -config in TLC invocation: {argv}")
                            assert cfg_path is not None
                            if not cfg_path.is_absolute():
                                run_cwd = kwargs.get("cwd")
                                cfg_path = (Path(run_cwd) if run_cwd else ROOT) / cfg_path
                            parsed_consts = _parse_cfg_constants(cfg_path.read_text(encoding="utf-8"))

                            tla_tokens = [tok for tok in argv if tok.endswith(".tla")]
                            if tla_tokens:
                                module = Path(tla_tokens[-1]).stem
                            else:
                                module = Path(argv[-1]).stem
                            self.assertIn(module, specs_by_module, f"Unknown TLA module in TLC invocation: {argv}")
                            spec = specs_by_module[module]

                            mut_val = parsed_consts.get("Mutation")
                            if mut_val in ('"none"', '"baseline"'):
                                return _make_proc(
                                    argv,
                                    0,
                                    "Model checking completed. No error has been found.\n",
                                    "",
                                    kwargs,
                                )

                            matched_mut = None
                            for mut in spec["mutations"]:
                                if all(parsed_consts.get(k) == v for k, v in mut["constants"].items()):
                                    matched_mut = mut
                                    break
                            self.assertIsNotNone(
                                matched_mut,
                                f"Could not match mutation constants {parsed_consts} for {module}",
                            )
                            assert matched_mut is not None

                            if fault_mode == "false_pass" and not injected_fault:
                                injected_fault = True
                                return _make_proc(
                                    argv,
                                    0,
                                    "Model checking completed. No error has been found.\n",
                                    "",
                                    kwargs,
                                )
                            if (
                                fault_mode == "wrong_property"
                                and not injected_fault
                                and matched_mut["expected_rc"] == 12
                            ):
                                injected_fault = True
                                return _make_proc(
                                    argv,
                                    12,
                                    "Error: Invariant UnrelatedWrongProperty is violated.\n",
                                    "",
                                    kwargs,
                                )

                            exp_rc = matched_mut["expected_rc"]
                            prop = matched_mut["expected_property"]
                            if exp_rc == 13:
                                msg = f"Error: Temporal property {prop} was violated.\n"
                            else:
                                msg = f"Error: Invariant {prop} is violated.\n"
                            return _make_proc(argv, exp_rc, msg, "", kwargs)

                        raise AssertionError(f"Unexpected mocked subprocess command: {argv}")

                    with mock.patch.object(self.formal_check.subprocess, "run", side_effect=fake_run):
                        rc, report = self.formal_check.run_checks(
                            require_stla=True,
                            stla_bin=str(dummy_stla),
                        )

                    summary = report.get("summary")
                    self.assertIsInstance(summary, dict)
                    if fault_mode == "all_caught":
                        self.assertEqual(rc, 0)
                        self.assertIs(report.get("ok"), True)
                        self.assertEqual(summary.get("mutations_missed"), 0)
                        self.assertEqual(summary.get("mutations_caught"), EXPECTED_TOTAL_MUTATIONS)
                        self.assertEqual(summary.get("baselines_passed"), 6)
                        self.assertEqual(summary.get("sany_passed"), 4)
                    else:
                        self.assertTrue(injected_fault, f"Expected to inject fault for {fault_mode}")
                        self.assertEqual(rc, 1)
                        self.assertIs(report.get("ok"), False)
                        self.assertGreaterEqual(summary.get("mutations_missed", 0), 1)

    def test_nonempty_manifest_with_empty_cases_fails_closed(self) -> None:
        with TemporaryDirectory(prefix="hflow-empty-cases-") as tmp:
            bad_manifest = Path(tmp) / "manifest.json"
            bad_manifest.write_text(
                json.dumps({
                    "schema_version": 1,
                    "sync_commit": "0" * 40,
                    "specs": [{
                        "id": "empty-cases-spec",
                        "module": "DeliveryGuardrails",
                        "tla": "formal/DeliveryGuardrails.tla",
                        "cfg": "formal/DeliveryGuardrails.cfg",
                        "cases": [],
                        "mutations": [],
                    }],
                }),
                encoding="utf-8",
            )
            for require_stla in (False, True):
                with self.subTest(require_stla=require_stla):
                    rc, report = self.formal_check.run_checks(
                        manifest_path=bad_manifest,
                        require_stla=require_stla,
                    )
                    self.assertEqual(rc, 1)
                    self.assertIs(report.get("ok"), False)
                    self.assertEqual(report.get("status"), "invalid_manifest")


class FormalVerificationLiveStlaGateTests(unittest.TestCase):
    """End-to-end gate executing real stla when installed on this host."""

    @unittest.skipUnless(_stla_available(), "stla binary not installed")
    def test_live_stla_formal_check_gate(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(FORMAL_CHECK_SCRIPT), "--require-stla", "--json"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"formal_check.py failed (rc={proc.returncode}):\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
        )
        payload = json.loads(proc.stdout)
        self.assertIs(payload.get("ok"), True)
        self.assertEqual(payload.get("status"), "passed")

        summary = payload.get("summary")
        self.assertIsInstance(summary, dict)
        self.assertEqual(summary.get("specs_total"), 4)
        self.assertEqual(summary.get("specs_passed"), 4)
        self.assertEqual(summary.get("sany_passed"), 4)
        self.assertEqual(summary.get("sany_failed"), 0)
        self.assertEqual(summary.get("baselines_total"), 6)
        self.assertEqual(summary.get("baselines_passed"), 6)
        self.assertEqual(summary.get("baselines_failed"), 0)
        self.assertEqual(summary.get("mutations_total"), EXPECTED_TOTAL_MUTATIONS)
        self.assertEqual(summary.get("mutations_caught"), EXPECTED_TOTAL_MUTATIONS)
        self.assertEqual(summary.get("mutations_missed"), 0)

        dag = next(spec for spec in payload["specs"] if spec["module"] == "DagSpeculativePipeline")
        mutations = {mutation["id"]: mutation for mutation in dag["mutations"]}
        for mut_id, invariant in EXPECTED_DAG_AUDIT_MUTATIONS.items():
            with self.subTest(mutation=mut_id):
                self.assertIn(mut_id, mutations)
                mutation = mutations[mut_id]
                self.assertTrue(mutation["caught"])
                self.assertEqual(mutation["returncode"], 12)
                self.assertIn(invariant, mutation["violated_properties"])

        scratch_hits: list[str] = []
        for entry in FORMAL_DIR.rglob("*"):
            name = entry.name
            if name == "states" or "_TTrace_" in name or name.endswith(".dump"):
                scratch_hits.append(str(entry.relative_to(ROOT)))
        self.assertEqual(
            scratch_hits,
            [],
            f"TLC scratch files/directories found under formal/: {scratch_hits}",
        )


if __name__ == "__main__":
    unittest.main()
