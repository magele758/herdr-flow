"""Unified hflow CLI with a guarded worker data plane and v1 compatibility."""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import math
import os
from collections.abc import Mapping
from dataclasses import fields, replace
from pathlib import Path
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import time
from typing import Any

_RESOLVED_CLI_ENTRY = (
    str(Path(sys.argv[0]).expanduser().resolve())
    if sys.argv and sys.argv[0] and sys.argv[0] != "-c" and Path(sys.argv[0]).expanduser().is_file()
    else ""
)

from . import config_ui, delivery, executor_manifest, graph, model_stack, repo_rules, retro, evolve_loop, notify_sound, selftest, sre_bridge, ui_verify, v1_driver, viz_tui, viz_web
from . import adapt_hooks, agy_switch, koto_driver, prune, research, shadow_sandbox, worktree_gc
from .comms import EventComms
from .contracts import (
    AuditVerdict, BoardTask, COMPUTE_POOL_MODES, CONTROL_PLANE_COMMANDS, ComputeRunResult, DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS,
    DEFAULT_DELIVERY_STALE_JUDGING_SECS, DELIVERY_AUTONOMY_MODES,
    DELIVERY_AUTONOMY_OPTIONS, DELIVERY_SHIP_MODES, DELIVERY_TARGETS, DeliveryPolicy,
    EventEmitter, ExecutionSpec, EXECUTION_PROFILE_OPTIONS, EXECUTION_PROFILES,
    DEFAULT_MIN_QUALITY_RELIABILITY, DEFAULT_MIN_RACE_QUALITY_SCORE,
    DEFAULT_SPECULATIVE_REPAIR_MIN_SCORE, DEFAULT_SPECULATIVE_REPAIR_MODE, SPECULATIVE_REPAIR_MODES,
    EXIT_CONFLICT, EXIT_FAILED, EXIT_FORBIDDEN, EXIT_INVALID_INPUT, EXIT_OK, EXIT_TIMEOUT,
    FORMATION_MODES, HFLOW_VERSION, MAX_CONCURRENT_JOBS, MAX_QUOTA_FAILOVERS, NextCheckpoint, RESEARCH_PRIVACY_MODES, RISK_TIERS, ResearchPolicy, SHORTCUT_MODES, SOUND_PRESETS, SOUND_TRIGGERS, TaskBoard,
    KOTO_CONFIRM_POLICIES, UI_VERIFY_BLOCK_ON, UI_VERIFY_DRIVERS, UI_VERIFY_MODES, UI_VERIFY_REVIEW_MODES, UiVerifyPolicy,
    VERDICT_DECISIONS, VERDICT_KINDS, VerifyResult, WORKER_BLOCKED_SUBCOMMANDS, WORKER_DATA_PLANE_COMMANDS, WORKER_VIEW_MODES,
    WORKER_VIEW_OPTIONS, WorkerIdentity, RunnerTelemetryStats,
    compute_pool_config, default_ledger_path, delivery_config, execution_profile_config, hflow_home, load_user_config,
    new_id, parse_strict_bool, sound_config, sre_webhook_config,
)
from .executor import HerdrFleetWorkerExecutor
from .compute_pool import ComputePool
from .fleet import _skip_alias, probe_fleet, sync_hflow_to_nodes
from .formations import FormationOrchestrator
from .ledger import Ledger, LedgerConflictError, LedgerError
from .memory import SharedMemory, validate_board_dag
from .qa_closeout import run_closeout, runner_family
from .resources import ResourceManager, canonical_verify_repo_key


def _ledger() -> Ledger:
    return Ledger()


class WorkerForbidden(Exception):
    pass


class _FlaggedStringAction(argparse.Action):
    """Record a string option while marking that the flag was explicitly supplied."""

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        setattr(namespace, self.dest, values)
        setattr(namespace, f"_{self.dest}_set", True)


def check_worker_guard(
    command: str, args: argparse.Namespace, identity: WorkerIdentity | None = None,
) -> tuple[bool, str]:
    ident = identity or WorkerIdentity.from_env()
    if not ident.is_worker:
        return True, ""
    action = getattr(args, "action", None)
    if command in CONTROL_PLANE_COMMANDS or (command, action) in WORKER_BLOCKED_SUBCOMMANDS:
        name = f"{command} {action}" if action else command
        return False, f"HFLOW_WORKER=1 严禁执行控制面命令 `{name}`（仅外层主控允许调度和收尾）。"
    if command == "wait" and (getattr(args, "batch", None) is not None or not getattr(args, "for_event", None)):
        return False, "HFLOW_WORKER=1 必须使用 `wait --for <type>`，且禁止 `--batch`。"
    if command not in WORKER_DATA_PLANE_COMMANDS:
        return False, f"HFLOW_WORKER=1 未授权执行命令 `{command}`。"
    return True, ""


def _command_tokens(argv: list[str]) -> list[str]:
    index = 0
    while index < len(argv):
        token = argv[index]
        if token in ("-C", "--cwd"):
            index += 2
        elif token.startswith(("-C", "--cwd=")):
            index += 1
        else:
            break
    return argv[index:]


_SPLIT_COMMAND_VALUE_OPTIONS = {
    "board": {"--run", "--file", "--expected-revision"},
    "verdict": {"--run", "--file", "--id", "--audit", "--against"},
    "research": {
        "--repo", "--research-dir", "--title", "--date", "--tags", "--status", "--summary", "--run",
        "--doc", "--tag", "--since", "--limit", "--topic", "--from-run", "--artifact", "--task", "--kind",
        "--from-worktree", "--path", "--from", "--as", "--privacy-check",
    },
}


def _extract_subcommand_action(name: str, tail: list[str]) -> str | None:
    value_options = _SPLIT_COMMAND_VALUE_OPTIONS.get(name)
    if value_options is None:
        return None
    tokens = iter(tail)
    expects_value = False
    for token in tokens:
        if token == "--":
            return next(tokens, None)
        if not token.startswith("-"):
            if not expects_value:
                return token
        expects_value = token in value_options
    return None


def _json_option(parser: argparse.ArgumentParser, *, events: bool = False) -> None:
    parser.add_argument("--json", action="store_true", help="输出 JSON")
    if events:
        parser.add_argument("--json-events", action="store_true", help="实时输出 NDJSON 事件")


def _run_options(parser: argparse.ArgumentParser, mode: str | None) -> None:
    if mode:
        parser.add_argument("positional_prompt", nargs="?", metavar="PROMPT")
    parser.add_argument("--mode", choices=(mode,) if mode else FORMATION_MODES)
    for option in (
        "spec-file", "repo", "project", "task-id", "title", "prompt", "verify", "host",
        "git-hub-host", "runner", "from-next", "subtasks-file", "target-sha", "mainline-verdict",
    ):
        parser.add_argument(f"--{option}")
    parser.add_argument(
        "--incremental-from",
        metavar="SHA",
        help="增量复审基线提交 SHA（仅聚焦 <sha>..HEAD 增量 diff）",
    )
    parser.add_argument(
        "--prior-verdict",
        metavar="ID",
        help="上轮判决 Verdict ID 或 JSON 路径（自动加载 prior_defects 并切入增量复审）",
    )
    parser.add_argument("--research-dir", help="本次 run 的仓库相对研究目录")
    parser.add_argument("--complexity", choices=("simple", "medium", "complex"))
    parser.add_argument("--risk-tier", choices=RISK_TIERS)
    parser.add_argument("--isolation", choices=("auto", "shared", "worktree"))
    parser.add_argument("--paths", action="append", metavar="PATHS")
    parser.add_argument("--hypothesis", action="append")
    parser.add_argument("--criteria", action="append")
    parser.add_argument("--post-mode", action="append", choices=FORMATION_MODES)
    for option in ("max-fix-rounds", "max-relays", "max-pair-cycles"):
        parser.add_argument(f"--{option}", type=int)
    parser.add_argument("--no-quota-failover", action="store_true", help="禁用额度耗尽后的自动切换")
    parser.add_argument(
        "--max-quota-failovers", type=int, default=None,
        help=f"额度切换次数上限，夹紧到 0..{MAX_QUOTA_FAILOVERS}",
    )
    for option in ("skip-audit", "protected", "auto-push", "dry-run", "auto-closeout", "allow-same-family"):
        parser.add_argument(f"--{option}", action="store_true")
    parser.add_argument("--no-viz", action="store_true", help="关闭自动发布图快照与后台打开 Herdr Flow 面板")
    parser.add_argument(
        "--view", choices=WORKER_VIEW_OPTIONS, default=None,
        help="子 coding-agent 视图模式：auto(读取本机默认，出厂 hidden 不抢焦点) | hidden | split | tabs",
    )
    parser.add_argument(
        "--delivery", choices=DELIVERY_AUTONOMY_OPTIONS, default=None,
        help="本次 run 的自主交付级别：auto | manual | judge | strict",
    )
    parser.add_argument(
        "--delivery-target", choices=DELIVERY_TARGETS, default=None,
        help="本次 run 的落地目标（local_commit … custom_ship）",
    )
    parser.add_argument("--ui-verify", dest="ui_verify_command", help="单测后界面录像命令；off/auto/always 视作模式")
    parser.add_argument("--ui-verify-mode", choices=UI_VERIFY_MODES, help="覆盖 uiVerify.mode，不传则保留 spec")
    parser.add_argument("--ui-url", help="覆盖 uiVerify 页面地址，不传则保留 spec")
    parser.add_argument("--ui-reviewer", help="覆盖 uiVerify 审查槽位，不传则保留 spec")
    parser.add_argument("--ui-criteria", action="append", default=None, help="追加一条界面验收标准，可重复")
    parser.add_argument("--ui-dual-review", action="store_true", help="启用第二审查员复核关键帧")
    parser.add_argument(
        "--ui-host", default=None,
        help="界面录像捕获主机：auto | local | <ssh 别名>，写入 uiVerify.captureHost",
    )
    parser.add_argument(
        "--profile", choices=EXECUTION_PROFILE_OPTIONS, default=None,
        help="覆盖本次执行档位：auto | balanced | turbo",
    )
    parser.add_argument(
        "--turbo", action="store_true",
        help="快捷启用本地全速 Turbo（等价 --profile turbo；不能与 --profile balanced 同用）",
    )
    parser.add_argument(
        "--max-concurrent", type=int, default=None,
        help=f"单次覆盖本机并发上限，夹紧到 1..{MAX_CONCURRENT_JOBS}",
    )
    _json_option(parser, events=True)
    parser.set_defaults(func=cmd_run, mode=mode)


def _data_options(parser: argparse.ArgumentParser, *, required_run: bool = False) -> None:
    # Run validation happens after the worker guard and can use the bound environment.
    parser.add_argument("--run", metavar="ID")
    parser.set_defaults(required_run=required_run)
    _json_option(parser)


def _data_subparsers(sub) -> None:
    mention = sub.add_parser("mention", help="向同一 run 的参与者发送消息")
    mention.add_argument("target")
    mention.add_argument("--text", required=True)
    mention.add_argument("--in-reply-to", default="")
    mention.add_argument("--subject-sha", default="")
    mention.add_argument("--no-wakeup", action="store_true")
    _data_options(mention)
    mention.set_defaults(func=cmd_data)

    group_help = {
        "note": "记录进展笔记或发布接力 Next 检查点",
        "artifact": "发布或查看带 SHA-256 的作业产物 Manifest",
        "verdict": "提交、查看或比对结构化判决 Verdict",
        "board": "查看或更新 DAG 任务板（apply 仅主控）",
    }
    for group, actions in (
        ("note", ("add", "next")), ("artifact", ("add", "list")),
        ("verdict", ("submit", "show", "compare")), ("board", ("show", "apply")),
    ):
        action_parsers = sub.add_parser(group, help=group_help[group]).add_subparsers(dest="action", required=True)
        for action in actions:
            parser = action_parsers.add_parser(action)
            _data_options(parser, required_run=group == "board" or action == "compare")
            parser.set_defaults(func=cmd_data)
            if (group, action) == ("note", "add"):
                source = parser.add_mutually_exclusive_group(required=True)
                source.add_argument("--text")
                source.add_argument("--file")
            elif (group, action) == ("note", "next"):
                source = parser.add_mutually_exclusive_group(required=True)
                source.add_argument("--file")
                source.add_argument("--snapshot-sha")
                parser.add_argument("--next", dest="next_instructions")
                parser.add_argument("--done", action="store_true")
            elif (group, action) == ("artifact", "add"):
                parser.add_argument("--file", required=True)
                parser.add_argument("--kind", required=True)
                parser.add_argument("--subject-sha", default="")
            elif action in ("submit", "apply"):
                parser.add_argument("--file", required=True)
                if action == "apply":
                    parser.add_argument("--expected-revision", type=int)
            elif action == "compare":
                parser.add_argument("--audit", required=True)
                parser.add_argument("--against", required=True)
            elif (group, action) == ("verdict", "show"):
                parser.add_argument("--id")


def _research_subparser(sub) -> None:
    group = sub.add_parser("research", help="管理项目内的研究文档", allow_abbrev=False)
    actions = group.add_subparsers(dest="action", required=True)
    init = actions.add_parser("init", help="初始化研究主题", allow_abbrev=False)
    init.add_argument("slug")
    init.add_argument("--title", default="")
    init.add_argument("--date", default="", metavar="YYYY-MM-DD")
    init.add_argument("--tags", action="append", help="逗号分隔的标签，可重复")
    init.add_argument("--status", choices=research.VALID_TOPIC_STATUSES, default="")
    init.add_argument("--summary", default="")
    init.add_argument("--run", dest="research_run", default="", metavar="ID")
    init.add_argument("--doc", action="append", default=[], metavar="FILE")
    init.add_argument("--reuse", action="store_true")

    listing = actions.add_parser("list", help="列出研究主题", allow_abbrev=False)
    listing.add_argument("--status", choices=research.VALID_TOPIC_STATUSES, default="")
    listing.add_argument("--tag", default="")
    listing.add_argument("--run", dest="research_run", default="", metavar="ID")
    listing.add_argument("--since", default="", metavar="YYYY-MM-DD")
    listing.add_argument("--limit", type=int)

    show = actions.add_parser("show", help="查看主题或文档", allow_abbrev=False)
    show.add_argument("topic")
    show.add_argument("--full", action="store_true")
    show.add_argument("--doc", default="", metavar="FILE")

    index = actions.add_parser("index", help="重建或检查研究索引", allow_abbrev=False)
    index.add_argument("--check", action="store_true", help="只检查索引是否需要更新")

    promote = actions.add_parser("promote", help="将已有材料收录到研究主题", allow_abbrev=False)
    promote.add_argument("--topic", required=True, metavar="ID|SLUG")
    promote.add_argument("--create", action="store_true")
    promote.add_argument("--title", default="")
    promote.add_argument("--date", default="", metavar="YYYY-MM-DD")
    promote.add_argument("--from-run", default="", metavar="ID")
    promote.add_argument("--artifact", default="", metavar="ID")
    promote.add_argument("--task", default="", metavar="ID")
    promote.add_argument("--kind", default="")
    promote.add_argument("--include-notes", action="store_true")
    promote.add_argument("--from-worktree", metavar="PATH")
    promote.add_argument("--path", action="append", default=[], metavar="REL_PATH")
    promote.add_argument("--include-ignored", action="store_true")
    promote.add_argument("--from", dest="from_paths", action="append", default=[], metavar="PATH")
    promote.add_argument("--as", dest="target_name", default="", metavar="NAME")
    promote.add_argument("--assets-subdir", action=argparse.BooleanOptionalAction, default=True)
    conflict = promote.add_mutually_exclusive_group()
    conflict.add_argument("--overwrite", dest="on_conflict", action="store_const", const="overwrite")
    conflict.add_argument("--rename-on-conflict", dest="on_conflict", action="store_const", const="rename")
    promote.set_defaults(on_conflict="fail")
    promote.add_argument("--privacy-check", choices=RESEARCH_PRIVACY_MODES, default="")

    for parser in (init, index, promote):
        parser.add_argument("--dry-run", action="store_true", help="预览变更")
    for parser in (init, listing, show, index, promote):
        parser.add_argument("--repo", metavar="PATH")
        parser.add_argument("--research-dir", metavar="REL_PATH")
        _json_option(parser)
        parser.set_defaults(func=cmd_research)


def _viz_subparsers(sub) -> None:
    diagram = sub.add_parser("graph", help="导出只读图快照", allow_abbrev=False)
    diagram.add_argument("--format", choices=("unicode", "ascii", "mermaid", "json", "html"), default="unicode")
    diagram.add_argument("--json", dest="format", action="store_const", const="json", help="等同 --format json")
    diagram.add_argument("--live", action="store_true")
    diagram.add_argument("--width", type=int, default=100)
    diagram.add_argument("--no-lineage", action="store_true")
    diagram.add_argument("--if-revision")
    diagram.add_argument("--after-seq", type=int)
    diagram.add_argument("--through-seq", type=int)
    diagram.add_argument("--limit", type=int)
    diagram.add_argument("--index", action="store_true", help="以 JSON 列出仓库近期 run 和批次")

    watch = sub.add_parser("watch", help="在终端观察图快照", allow_abbrev=False)
    watch.add_argument("--interval", type=float, default=0.75)
    watch.add_argument("--live", action="store_true")

    ui = sub.add_parser("ui", help="启动本机只读图谱网页", allow_abbrev=False)
    ui.add_argument("--port", type=int, default=0)
    ui.add_argument("--no-open", action="store_true")
    ui.add_argument("--idle-timeout", type=int, default=0, metavar="SECONDS")

    for parser, handler in ((diagram, cmd_graph), (watch, cmd_watch), (ui, cmd_ui)):
        scope = parser.add_mutually_exclusive_group()
        scope.add_argument("--run", metavar="ID")
        scope.add_argument("--batch", metavar="ID")
        parser.add_argument("--repo", metavar="PATH")
        parser.set_defaults(func=handler)


def _models_subparsers(sub) -> None:
    models = sub.add_parser("models", help="查看、刷新、固定或诊断自适应模型栈", allow_abbrev=False)
    models.add_argument("--cli", dest="show_cli", help="按 CLI 过滤")
    models.add_argument("--tier", dest="show_tier", choices=("high", "mid", "low", "audit"), help="按档位过滤")
    models.add_argument(
        "--refresh", dest="show_refresh", action="store_true",
        help="先完整探测并刷新本地模型目录（不走 TTL/mtime 增量刷新）",
    )
    models.add_argument("--verbose", dest="show_verbose", action="store_true", help="显示候选数、候补模型与目录元数据")
    models.add_argument("--json", dest="show_json", action="store_true", help="输出 JSON")
    models.set_defaults(func=cmd_models)

    msub = models.add_subparsers(dest="models_action")

    m_show = msub.add_parser(
        "show",
        help="展示全部逻辑槽位的实时解析结果；目录 TTL 过期或源文件 mtime 变化时自动刷新过期 CLI",
        allow_abbrev=False,
    )
    m_show.add_argument("--cli", help="按 CLI 过滤")
    m_show.add_argument("--tier", choices=("high", "mid", "low", "audit"), help="按档位过滤")
    m_show.add_argument("--refresh", action="store_true", help="先完整探测并刷新本地模型目录（不走 TTL/mtime 增量刷新）")
    m_show.add_argument("--verbose", action="store_true", help="显示候选数、候补模型与告警")
    _json_option(m_show)
    m_show.set_defaults(func=cmd_models)

    m_refresh = msub.add_parser("refresh", help="并行探测已安装 CLI 并更新本地模型目录", allow_abbrev=False)
    m_refresh.add_argument("--cli", nargs="+", action="extend", help="仅刷新指定 CLI")
    _json_option(m_refresh)
    m_refresh.set_defaults(func=cmd_models)

    m_list = msub.add_parser("list", help="跨 CLI 检索已发现的模型目录", allow_abbrev=False)
    m_list.add_argument("--cli", help="按 CLI 过滤")
    m_list.add_argument("--family", help="按模型族过滤")
    m_list.add_argument("--filter", help="按关键字过滤（不区分大小写）")
    m_list.add_argument("--refresh", action="store_true", help="查询前先刷新目录")
    _json_option(m_list)
    m_list.set_defaults(func=cmd_models)

    m_pin = msub.add_parser("pin", help="将逻辑槽位固定到指定模型 ID", allow_abbrev=False)
    m_pin.add_argument("slot", help="逻辑槽位（如 cursor-high / omp-glm）")
    m_pin.add_argument("model_id", help="目标模型 ID")
    m_pin.add_argument("--force", action="store_true", help="忽略目录缺失或策略拦截强制固定")
    _json_option(m_pin)
    m_pin.set_defaults(func=cmd_models)

    m_unpin = msub.add_parser("unpin", help="解除逻辑槽位的手动固定，恢复自适应选型", allow_abbrev=False)
    m_unpin.add_argument("slot", help="逻辑槽位")
    _json_option(m_unpin)
    m_unpin.set_defaults(func=cmd_models)

    m_stats = msub.add_parser("stats", help="查看经验可靠度与失败域统计", allow_abbrev=False)
    m_stats.add_argument("--days", type=float, default=7.0, help="滚动统计天数（默认 7）")
    m_stats.add_argument(
        "--by", choices=("runner", "model", "family", "slot-model", "slot_model"),
        default="runner", help="分组维度",
    )
    _json_option(m_stats)
    m_stats.set_defaults(func=cmd_models)

    m_doctor = msub.add_parser("doctor", help="诊断 CLI 发现、槽位解析、异构覆盖与降级状态", allow_abbrev=False)
    m_doctor.add_argument("--no-refresh", action="store_true", help="使用缓存目录而不重新探测")
    _json_option(m_doctor)
    m_doctor.set_defaults(func=cmd_models)

    m_diff = msub.add_parser(
        "diff",
        help="检测模型目录与槽位漂移；先按 TTL/mtime 自动刷新过期目录，仅给出安全迁移提示",
        allow_abbrev=False,
    )
    m_diff.add_argument("--cli", help="按 CLI 过滤漂移事件")
    _json_option(m_diff)
    m_diff.set_defaults(func=cmd_models)

    m_register = msub.add_parser(
        "register",
        help="发现尚未注册的新模型，或将指定模型一键注册为逻辑槽位",
        allow_abbrev=False,
    )
    m_register.add_argument(
        "target",
        nargs="?",
        help="CLI 名称（如 agy / cursor / omp）或 cli:model_id 简写（如 agy:gemini-helium-xhigh）；省略时进入发现模式",
    )
    m_register.add_argument(
        "model_id",
        nargs="?",
        help="目标模型 ID（当 target 为 CLI 名称时传入）",
    )
    m_register.add_argument(
        "--discover",
        action="store_true",
        help="列出已发现但尚未注册为槽位的新模型（不传 target 时默认启用）",
    )
    m_register.add_argument("--cli", help="在发现模式下按 CLI 过滤")
    m_register.add_argument("--slot", help="自定义新槽位 ID（省略则自动生成）")
    m_register.add_argument(
        "--tier",
        choices=("high", "mid", "low", "audit"),
        help="目标档位池（省略则自动推断）",
    )
    m_register.add_argument(
        "--extra-tier",
        action="append",
        choices=("high", "mid", "low", "audit"),
        help="额外加入的档位池（可重复传入）",
    )
    m_register.add_argument(
        "--policy",
        choices=("pin", "track_family"),
        default=None,
        help="槽位绑定策略（默认 pin）",
    )
    m_register.add_argument(
        "--prepend",
        action="store_true",
        help="将新槽位插入档位池首位而非末尾",
    )
    m_register.add_argument(
        "--no-tier",
        action="store_true",
        help="仅创建逻辑槽位，不自动加入 tiers 档位池",
    )
    m_register.add_argument(
        "--include-pattern",
        action="append",
        help="显式指定 include_patterns（可重复传入）",
    )
    m_register.add_argument(
        "--include-fast",
        action="store_true",
        help="发现模式下包含 fast 变体模型",
    )
    m_register.add_argument(
        "--include-disabled",
        action="store_true",
        help="发现模式下包含已在配置中禁用的模型",
    )
    m_register.add_argument(
        "--overwrite",
        action="store_true",
        help="覆盖已存在的同名逻辑槽位",
    )
    m_register.add_argument(
        "--force",
        action="store_true",
        help="忽略目录缺失或策略拦截强制注册",
    )
    m_register.add_argument(
        "--dry-run",
        action="store_true",
        help="仅预览注册结果与解析效果，不写入 config.json",
    )
    m_register.add_argument(
        "--refresh",
        action="store_true",
        help="执行前先探测并刷新本地模型目录",
    )
    _json_option(m_register)
    m_register.set_defaults(func=cmd_models)


def _rules_and_config_subparsers(sub) -> None:
    rules = sub.add_parser("rules", help="管理本机仓库 Rules 插件（$HFLOW_HOME/rules）", allow_abbrev=False)
    rsub = rules.add_subparsers(dest="rules_action", required=True)
    r_list = rsub.add_parser("list", help="列出全部规则包（含已禁用）", allow_abbrev=False)
    r_match = rsub.add_parser("match", help="解析仓库身份并列出命中的规则包", allow_abbrev=False)
    r_match.add_argument("--repo", metavar="PATH")
    r_show = rsub.add_parser("show", help="查看单个规则包", allow_abbrev=False)
    r_show.add_argument("pack_id")
    r_check = rsub.add_parser("check", help="在指定阶段执行命中规则包的门禁", allow_abbrev=False)
    r_check.add_argument("--repo", metavar="PATH")
    r_check.add_argument("--stage", choices=repo_rules.VALID_RULE_STAGES, default="verify")
    r_check.add_argument("--work-dir", metavar="DIR")
    r_check.add_argument("--target-sha", default="", metavar="SHA")
    r_check.add_argument("--base-sha", default="", metavar="SHA")
    r_check.add_argument("--plan-only", action="store_true", help="只计划不执行有副作用的门禁（apply=False）")
    r_check.add_argument("--produce", action="store_true", help="允许检查脚本生成证据")
    r_init = rsub.add_parser("init", help="生成规则包模板", allow_abbrev=False)
    r_init.add_argument("pack_id")
    r_init.add_argument("--repo", metavar="PATH")
    r_init.add_argument("--title", default="")
    r_init.add_argument("--force", action="store_true")
    r_deliver = rsub.add_parser("init-delivery", help="为仓库写入或更新自主交付规则", allow_abbrev=False)
    r_deliver.add_argument("pack_id", nargs="?", default="")
    r_deliver.add_argument("--repo", metavar="PATH")
    r_deliver.add_argument("--target", choices=DELIVERY_TARGETS, default="pr_auto_merge")
    r_deliver.add_argument("--autonomy", choices=DELIVERY_AUTONOMY_MODES, default="judge")
    r_deliver.add_argument("--branch", default="")
    r_deliver.add_argument("--ship-mode", choices=DELIVERY_SHIP_MODES, default="shell")
    r_deliver.add_argument("--ship-cmd", action="append", default=[])
    r_deliver.add_argument("--ship-instructions", default="")
    r_deliver.add_argument("--post-verify", action="append", default=[])
    r_deliver.add_argument("--rollback-cmd", default="")
    r_deliver.add_argument("--title", default="")
    r_deliver.add_argument("--force", action="store_true")
    for parser in (r_list, r_match, r_show, r_check, r_init, r_deliver):
        _json_option(parser)
        parser.set_defaults(func=cmd_rules)

    config = sub.add_parser("config", help="本机配置中心：执行器、模型、槽位与仓库规则", allow_abbrev=False)
    config.add_argument("--port", type=int, default=0)
    config.add_argument("--no-open", action="store_true")
    config.add_argument("--idle-timeout", type=int, default=0, metavar="SECONDS")
    config.set_defaults(func=cmd_config, json=False)
    csub = config.add_subparsers(dest="config_action")
    c_ui = csub.add_parser("ui", help="启动本机配置中心网页", allow_abbrev=False)
    c_ui.add_argument("--port", type=int, default=argparse.SUPPRESS)
    c_ui.add_argument("--no-open", action="store_true", default=argparse.SUPPRESS)
    c_ui.add_argument("--idle-timeout", type=int, default=argparse.SUPPRESS, metavar="SECONDS")
    c_show = csub.add_parser("show", help="查看当前生效配置", allow_abbrev=False)
    c_show.add_argument("--refresh", action="store_true", help="先刷新本地模型目录")
    c_exec = csub.add_parser("set-executor", help="新增或修改执行器", allow_abbrev=False)
    c_exec.add_argument("cli")
    for option in ("bin", "label", "family", "model-flag"):
        c_exec.add_argument(f"--{option}")
    toggle = c_exec.add_mutually_exclusive_group()
    toggle.add_argument("--enable", dest="enabled", action="store_const", const=True)
    toggle.add_argument("--disable", dest="enabled", action="store_const", const=False)
    c_add = csub.add_parser("add-model", help="为执行器添加自定义模型", allow_abbrev=False)
    c_add.add_argument("cli")
    c_add.add_argument("model_id")
    c_add.add_argument("--name")
    c_add.add_argument("--family")
    c_add.add_argument("--effort")
    c_remove = csub.add_parser("remove-model", help="移除执行器的自定义模型", allow_abbrev=False)
    c_remove.add_argument("cli")
    c_remove.add_argument("model_id")
    c_slot = csub.add_parser("set-slot", help="新增或修改逻辑槽位", allow_abbrev=False)
    c_slot.add_argument("slot")
    c_slot.add_argument("--cli")
    c_slot.add_argument("--tier", choices=tuple(model_stack.INTENT_TIERS))
    c_slot.add_argument("--mode", choices=("pin", "native", "adaptive", "track_latest", "track_family", "canary"))
    c_slot.add_argument("--model")
    c_slot.add_argument("--fallback")
    c_slot.add_argument("--lineage")
    c_slot.add_argument("--allow-provider", action="append", default=None, metavar="PROVIDER",
                        help="允许的 provider，可重复")
    c_slot.add_argument("--deny-provider", action="append", default=None, metavar="PROVIDER",
                        help="拒绝的 provider，可重复")
    c_slot.add_argument("--include-pattern", action="append", default=None, metavar="PATTERN",
                        help="覆盖槽位 include_patterns，可重复")
    c_slot.add_argument("--clear-include-patterns", action="store_true",
                        help="清除槽位 include_patterns，恢复内置通配或空列表")
    c_del_slot = csub.add_parser("delete-slot", help="删除逻辑槽位（含内置槽位禁用移除）", allow_abbrev=False)
    c_del_slot.add_argument("slot")
    c_res_slot = csub.add_parser("restore-slot", help="恢复已删除的内置逻辑槽位", allow_abbrev=False)
    c_res_slot.add_argument("slot")
    c_ui_verify = csub.add_parser("set-ui-verify", help="设置本机界面录像验证默认策略", allow_abbrev=False)
    c_ui_verify.add_argument("--mode", choices=UI_VERIFY_MODES)
    c_ui_verify.add_argument("--reviewer", help="审查槽位或执行器；空字符串表示清除")
    c_ui_verify.add_argument("--review-mode", choices=UI_VERIFY_REVIEW_MODES)
    c_ui_verify.add_argument("--max-duration", type=int, help="录像上限秒数，5–300")
    c_ui_verify.add_argument("--block-on", choices=UI_VERIFY_BLOCK_ON)
    c_ui_verify.add_argument("--reset", action="store_true", help="删除本机 ui_verify 覆盖，恢复内置默认")
    c_ui_verify.set_defaults(dual_review=None, cleanup_raw_capture=None)
    dual = c_ui_verify.add_mutually_exclusive_group()
    dual.add_argument("--dual-review", dest="dual_review", action="store_const", const=True)
    dual.add_argument("--no-dual-review", dest="dual_review", action="store_const", const=False)
    raw_capture = c_ui_verify.add_mutually_exclusive_group()
    raw_capture.add_argument("--cleanup-raw-capture", dest="cleanup_raw_capture", action="store_const", const=True)
    raw_capture.add_argument("--no-cleanup-raw-capture", dest="cleanup_raw_capture", action="store_const", const=False)
    c_view = csub.add_parser(
        "set-view", help="设置本机子 coding-agent 默认视图模式（hidden/split/tabs）", allow_abbrev=False,
    )
    c_view.add_argument("view", nargs="?", choices=WORKER_VIEW_MODES)
    c_view.add_argument("--reset", action="store_true")
    _json_option(c_view)
    c_profile = csub.add_parser(
        "set-profile", help="设置本机执行档位（balanced/turbo）与本地 Turbo 参数", allow_abbrev=False,
    )
    c_profile.add_argument("profile", nargs="?", choices=EXECUTION_PROFILES)
    c_profile.add_argument("--local-max-concurrent", type=int, help="Turbo 本机并发上限（1–64）")
    c_profile.add_argument("--race-candidates", type=int, help="赛马默认路数（2–64）")
    c_profile.add_argument(
        "--speculative-repair", action=argparse.BooleanOptionalAction, default=None,
        help="失败后是否启动竞速修补",
    )
    c_profile.add_argument(
        "--parallel-qa", action=argparse.BooleanOptionalAction, default=None,
        help="是否并行执行 QA",
    )
    c_profile.add_argument(
        "--speculative-repair-mode", choices=SPECULATIVE_REPAIR_MODES,
        help="竞速修补择优模式（quality_gated / best_of_all）",
    )
    c_profile.add_argument(
        "--speculative-repair-min-score", type=float,
        help="quality_gated 提前胜出的最低审计分（0.0–1.0）",
    )
    c_profile.add_argument(
        "--min-race-quality-score", type=float,
        help="赛马质量门槛（0.0–1.0）",
    )
    c_profile.add_argument(
        "--min-quality-reliability", type=float,
        help="runner 可靠度门槛（样本不少于 3 时低于该值默认不入场，0.0–1.0）",
    )
    c_profile.add_argument("--reset", action="store_true", help="删除本机执行档位覆盖，恢复内置默认")
    c_delivery = csub.add_parser("set-delivery", help="设置本机自主交付与 Release Judge 默认策略", allow_abbrev=False)
    c_delivery.add_argument("--autonomy", choices=DELIVERY_AUTONOMY_MODES)
    c_delivery.add_argument("--default-target", choices=DELIVERY_TARGETS)
    c_delivery.add_argument("--judge-slot")
    c_delivery.add_argument("--min-confidence", type=float)
    c_delivery.add_argument("--max-fix-rounds", type=int)
    c_delivery.add_argument("--ci-timeout", type=int)
    c_delivery.add_argument(
        "--judge-timeout", type=int, default=None,
        help="Release Judge 无头裁判超时秒数（30-1800）",
    )
    c_delivery.add_argument("--reset", action="store_true", help="删除本机 delivery 覆盖，恢复内置默认")
    c_compute = csub.add_parser("set-compute", help="设置本机远程计算池", allow_abbrev=False)
    compute_switch = c_compute.add_mutually_exclusive_group()
    compute_switch.add_argument("--enable", action="store_true", help="启用计算池")
    compute_switch.add_argument("--disable", action="store_true", help="关闭计算池")
    c_compute.add_argument("--mode", choices=COMPUTE_POOL_MODES, help="off | auto | remote")
    c_compute.add_argument("--hosts", help="允许的主机别名或通配，逗号分隔")
    c_compute.add_argument("--exclude", help="排除的主机别名或通配，逗号分隔")
    c_compute.add_argument("--max-slots", help="每台主机槽位上限，形如 host=N,...")
    c_compute.add_argument("--ui-host", help="界面捕获主机：auto | local | <别名>")
    c_compute.add_argument("--verify-host", help="验证主机：auto | local | <别名>，空字符串表示清除")
    c_compute.add_argument("--shard-verify", action=argparse.BooleanOptionalAction, default=None, help="是否分片验证")
    c_compute.add_argument("--cache", action=argparse.BooleanOptionalAction, default=None, help="是否启用验证缓存")
    c_compute.add_argument(
        "--fallback-local", action=argparse.BooleanOptionalAction, default=None,
        help="远端不可用时是否回退本机",
    )
    c_delivery.set_defaults(dual_for_high_risk=None, notify_inbox=None, notify_on_delivered=None)
    dual_risk = c_delivery.add_mutually_exclusive_group()
    dual_risk.add_argument("--dual-high-risk", dest="dual_for_high_risk", action="store_const", const=True)
    dual_risk.add_argument("--no-dual-high-risk", dest="dual_for_high_risk", action="store_const", const=False)
    inbox = c_delivery.add_mutually_exclusive_group()
    inbox.add_argument("--inbox", dest="notify_inbox", action="store_const", const=True)
    inbox.add_argument("--no-inbox", dest="notify_inbox", action="store_const", const=False)
    delivered_note = c_delivery.add_mutually_exclusive_group()
    delivered_note.add_argument("--notify-delivered", dest="notify_on_delivered", action="store_const", const=True)
    delivered_note.add_argument("--no-notify-delivered", dest="notify_on_delivered", action="store_const", const=False)
    c_research = csub.add_parser("set-research", help="设置本机项目研究默认策略", allow_abbrev=False)
    c_research.add_argument("--default-dir", metavar="REL_PATH")
    c_research.add_argument("--inject-context", choices=("true", "false"))
    c_research.add_argument("--max-context-topics", type=int, help="上下文主题数上限，0–50")
    c_research.add_argument("--max-context-chars", type=int, help="上下文字数上限，0–8000")
    c_research.add_argument("--auto-index", dest="auto_index_on_closeout", choices=("true", "false"))
    c_research.add_argument("--privacy-check", choices=RESEARCH_PRIVACY_MODES)
    c_research.add_argument("--reset", action="store_true", help="删除本机研究策略覆盖")
    c_sre = csub.add_parser("set-sre", help="设置可选 SRE 告警 Webhook（令牌不写入 config.json）", allow_abbrev=False)
    sre_switch = c_sre.add_mutually_exclusive_group()
    sre_switch.add_argument("--enable", action="store_true", help="启用 SRE Webhook")
    sre_switch.add_argument("--disable", action="store_true", help="关闭 SRE Webhook")
    c_sre.add_argument("--url", help="告警 Webhook URL（http/https，不得内嵌凭据）")
    c_sre.add_argument("--token-env", help="存放 Bearer 令牌的环境变量名")
    c_sre.add_argument("--token-file", help="权限 0600 的令牌文件路径；内容不会写入 config.json")
    c_sre.add_argument("--timeout", type=int, help="请求超时秒数，1–30")
    c_sre.add_argument(
        "--node-map", action="append", default=None, metavar="ALIAS=TARGET",
        help="节点别名映射，逗号分隔 alias=target，可重复；在现有映射上合并",
    )
    c_sre.add_argument("--clear-node-map", action="store_true", help="先清空节点映射，再合并本次 --node-map")
    notify = c_sre.add_mutually_exclusive_group()
    notify.add_argument("--notify-on-doctor", dest="notify_on_doctor", action="store_const", const=True,
                        help="doctor 发现真实故障时上报")
    notify.add_argument("--no-notify-on-doctor", dest="notify_on_doctor", action="store_const", const=False,
                        help="关闭 doctor 自动上报")
    c_sre.add_argument("--reset", action="store_true", help="删除本机 sre_webhook 配置")
    c_sre.set_defaults(notify_on_doctor=None)
    c_sound = csub.add_parser("set-sound", help="设置本机任务完成提示音（默认牛叫 cow-mooing）", allow_abbrev=False)
    sound_switch = c_sound.add_mutually_exclusive_group()
    sound_switch.add_argument("--enable", dest="enabled", action="store_const", const=True, help="启用任务完成提示音")
    sound_switch.add_argument("--disable", dest="enabled", action="store_const", const=False, help="关闭任务完成提示音")
    c_sound.add_argument("--sound", choices=SOUND_PRESETS, help="内置提示音预设（如 cow-mooing）")
    c_sound.add_argument("--file", dest="custom_file", help="自定义音频文件路径；空字符串 '' 恢复内置音效")
    c_sound.add_argument(
        "--triggers", default=None,
        help=f"自动播放触发点，逗号分隔（{','.join(SOUND_TRIGGERS)} 或 none；默认 deliver,closeout）",
    )
    sound_fail = c_sound.add_mutually_exclusive_group()
    sound_fail.add_argument("--on-failure", dest="on_failure", action="store_const", const=True, help="任务失败时也播放提示音")
    sound_fail.add_argument("--no-on-failure", dest="on_failure", action="store_const", const=False, help="任务失败时不播放提示音")
    c_sound.add_argument("--test", action="store_true", help="立即试听当前或刚保存的提示音")
    c_sound.add_argument("--reset", action="store_true", help="删除本机 sound 覆盖，恢复内置默认")
    c_sound.set_defaults(enabled=None, on_failure=None)
    for parser in (
        c_show, c_exec, c_add, c_remove, c_slot, c_del_slot, c_res_slot, c_ui_verify, c_profile, c_delivery,
        c_compute, c_research, c_sre, c_sound,
    ):
        _json_option(parser)
    c_ui.set_defaults(json=False)


def _retro_subparser(sub) -> None:
    p = sub.add_parser("retro", help="一键复盘近期运行日志与执行模式，可选自动调 agy 审查/修复", allow_abbrev=False)
    p.add_argument("--days", type=int, default=retro.DEFAULT_RETRO_DAYS, help="统计最近 N 天（<=0 表示不限天数，默认 7）")
    p.add_argument("--limit", type=int, default=retro.DEFAULT_RETRO_LIMIT, help="最多分析最近 N 次 run（默认 200）")
    p.add_argument("--run", default="", help="只复盘指定 run_id")
    p.add_argument("--repo", default="", help="按目标仓库路径过滤")
    p.add_argument("--formation", default="", choices=("", *FORMATION_MODES), help="按队形过滤")
    p.add_argument("--review", action="store_true", help="自动调用 agy 对复盘问题进行只读根因审查并输出修复方案")
    p.add_argument("--fix", action="store_true", help="自动在隔离 worktree 中调用 agy 审查并修复，再跑 L0+打包硬验收")
    p.add_argument("--apply", action="store_true", help="配合 --fix：验收通过后自动合入 main 并重新安装 ~/.local/bin/hflow")
    p.add_argument("--runner", default=retro.DEFAULT_RETRO_RUNNER, help="审查/修复使用的 Runner（默认 agy）")
    p.add_argument("--hflow-repo", default="", help="herdr-flow 源码仓路径（默认自动识别）")
    p.add_argument("--out", default="", help="额外导出 Markdown 报告路径")
    p.add_argument("--no-live", action="store_true", help="跳过实时 hc 终端扫描")
    p.add_argument("--dry-run", action="store_true", help="仅生成复盘包与 agy 提示词，不执行审查/修复")
    _json_option(p)
    p.set_defaults(func=cmd_retro)


def _selftest_and_evolve_subparsers(sub) -> None:
    st = sub.add_parser("selftest", help="运行阶梯自检（L0/L1/L2/L3/all-offline/all）", allow_abbrev=False)
    st.add_argument("--tier", choices=selftest.VALID_TIERS, default="l0", help="自检层级（默认 l0）")
    st.add_argument("--repo-tests", action="store_true", help="在源码仓内运行完整仓库 unittest 集")
    st.add_argument(
        "--require-cli", nargs="+", action="extend", default=[], metavar="NAME",
        help="将指定 CLI 缺失视为 FAIL",
    )
    st.add_argument("--live-smoke", action="store_true", help="L2 中执行 1 次真实最小 CLI 冒烟请求")
    st.add_argument("--smoke-runner", default="", metavar="RUNNER", help="指定 --live-smoke 使用的 Runner")
    st.add_argument("--model", default="", metavar="SLUG", help="指定 L2 live-smoke 使用的模型 slug")
    st.add_argument("--sandbox", choices=("shadow", "host"), default="shadow",
                    help="L2 探针沙箱模式：shadow（默认隔离）| host")
    st.add_argument("--no-record", action="store_true", help="不向本地故障账本写入新事件")
    _json_option(st)
    st.set_defaults(func=cmd_selftest)

    ev = sub.add_parser("evolve", help="自进化故障账本审查、本地修复与脱敏回归夹具导出", allow_abbrev=False)
    ev_sub = ev.add_subparsers(dest="evolve_action", required=True)

    ev_status = ev_sub.add_parser("status", help="查看本地去敏故障账本与待审演进提案", allow_abbrev=False)
    ev_status.add_argument("--all", action="store_true", help="包含已解决/已导出/已忽略的历史事件")
    _json_option(ev_status)
    ev_status.set_defaults(func=cmd_evolve)

    ev_rec = ev_sub.add_parser("recommend", help="生成可执行的自进化建议，或查看单条提案", allow_abbrev=False)
    ev_rec.add_argument("--id", default="", dest="proposal_id", metavar="PROPOSAL_ID", help="查看指定提案详情")
    _json_option(ev_rec)
    ev_rec.set_defaults(func=cmd_evolve)

    ev_exp = ev_sub.add_parser("export-fixture", help="导出通过严格隐私门禁的 L0 回归 fixture JSON", allow_abbrev=False)
    ev_exp.add_argument("--id", required=True, dest="incident_id", help="故障事件 ID")
    ev_exp.add_argument("--out", default="", metavar="DIR", help="输出目录（默认 tests/fixtures/incidents）")
    _json_option(ev_exp)
    ev_exp.set_defaults(func=cmd_evolve)

    ev_apply = ev_sub.add_parser("apply", help="本机安全自愈，或批准指定演进提案", allow_abbrev=False)
    ev_apply.add_argument("--id", default="", dest="proposal_id", metavar="PROPOSAL_ID", help="批准指定提案；省略则执行全局本机自愈")
    ev_apply.add_argument("--out", default="", metavar="DIR", help="提案落地产物输出目录")
    _evolve_plan_flags(ev_apply)
    _json_option(ev_apply)
    ev_apply.set_defaults(func=cmd_evolve)

    ev_dis = ev_sub.add_parser("dismiss", help="忽略故障事件，或以 prp- 前缀驳回演进提案", allow_abbrev=False)
    ev_dis.add_argument("--id", required=True, dest="incident_id", help="故障事件 ID 或 prp- 提案 ID")
    ev_dis.add_argument("--reason", default="", help="驳回原因")
    _evolve_plan_flags(ev_dis)
    _json_option(ev_dis)
    ev_dis.set_defaults(func=cmd_evolve)

    ev_snooze = ev_sub.add_parser("snooze", help="暂缓指定演进提案", allow_abbrev=False)
    ev_snooze.add_argument("--id", required=True, dest="proposal_id", metavar="PROPOSAL_ID", help="提案 ID")
    ev_snooze.add_argument("--days", type=int, default=7, help="暂缓天数（默认 7）")
    ev_snooze.add_argument("--reason", default="", help="暂缓原因")
    _evolve_plan_flags(ev_snooze)
    _json_option(ev_snooze)
    ev_snooze.set_defaults(func=cmd_evolve)

    ev_undo = ev_sub.add_parser("undo", help="撤销已落地的演进提案", allow_abbrev=False)
    ev_undo.add_argument("--id", required=True, dest="proposal_id", metavar="PROPOSAL_ID", help="提案 ID")
    _evolve_plan_flags(ev_undo)
    _json_option(ev_undo)
    ev_undo.set_defaults(func=cmd_evolve)

    ev_review = ev_sub.add_parser("review", help="对指定 run 或仓库执行演进审查", allow_abbrev=False)
    ev_review.add_argument("--run", default="", metavar="RUN_ID", help="指定 run_id")
    ev_review.add_argument("--repo", default="", metavar="PATH", help="目标仓库路径")
    ev_review.add_argument("--llm", action="store_true", help="启用 LLM 审查")
    ev_review.add_argument("--runner", default="auto", metavar="AUTO", help="审查 Runner（默认 auto）")
    _evolve_plan_flags(ev_review)
    _json_option(ev_review)
    ev_review.set_defaults(func=cmd_evolve)


def _executors_subparsers(sub) -> None:
    executors = sub.add_parser("executors", help="只读查看内置与本地执行器声明式清单", allow_abbrev=False)
    esub = executors.add_subparsers(dest="executors_action", required=True)
    e_list = esub.add_parser("list", help="列出全部已加载执行器", allow_abbrev=False)
    _json_option(e_list)
    e_list.set_defaults(func=cmd_executors)
    e_show = esub.add_parser("show", help="展示单个执行器的完整声明式清单", allow_abbrev=False)
    e_show.add_argument("cli", help="执行器 CLI 名")
    _json_option(e_show)
    e_show.set_defaults(func=cmd_executors)
    e_probe = esub.add_parser("probe", help="只读探测执行器帮助与能力（默认 shadow 沙箱）", allow_abbrev=False)
    e_probe.add_argument("cli", help="执行器 CLI 名")
    e_probe.add_argument("--model", default="", metavar="ID", help="记录探测关联的模型 ID，不发起可变请求")
    e_probe.add_argument("--sandbox", choices=("shadow", "host"), default="shadow",
                         help="探针沙箱模式：shadow（默认）| host")
    _json_option(e_probe)
    e_probe.set_defaults(func=cmd_executors)
    e_events = esub.add_parser("events", help="查看执行中与任务后捕获的适配漂移事件", allow_abbrev=False)
    e_events.add_argument("--cli", default="", help="按执行器 CLI 过滤")
    e_events.add_argument("--limit", type=int, default=50, help="最多返回的事件条数（默认 50）")
    _json_option(e_events)
    e_events.set_defaults(func=cmd_executors)


def _ui_verify_subparser(sub) -> None:
    ui = sub.add_parser("ui-verify", help="单测后的界面录像验证", allow_abbrev=False)
    ui.add_argument("--run", metavar="ID")
    ui.add_argument("--repo", metavar="PATH")
    ui.add_argument("--url", help="页面地址；给出后按 always 执行")
    ui.add_argument("--dev-server", help="本地 dev server 命令")
    ui.add_argument("--command", help="自定义录制命令")
    ui.add_argument("--video", metavar="PATH", help="直接审查已有 .mp4/.webm 录像（跳过录制，适合工作流辅助调试）")
    ui.add_argument("--telemetry", metavar="PATH", help="配合 --video 提供的可选 telemetry.json 路径")
    ui.add_argument("--context", default="", help="补充排查目标或工作流预期行为，供视觉审查模型聚焦")
    ui.add_argument("--reviewer")
    ui.add_argument("--review-mode", choices=UI_VERIFY_REVIEW_MODES)
    ui.add_argument("--ui-criteria", action="append", default=None, help="追加一条界面验收标准，可重复")
    ui.add_argument("--ui-dual-review", action="store_true", help="启用第二审查员复核关键帧")
    ui.add_argument("--max-duration", type=int, metavar="SECONDS")
    ui.add_argument("--scenario-file", metavar="FILE")
    ui.add_argument("--driver", choices=UI_VERIFY_DRIVERS, help="界面验证驱动：playwright（默认）| skydive（OpenAI Skydive 桌面 E2E，仅 macOS 本机）| koto（本机 Koto 桌面 E2E，无额度限制）")
    ui.add_argument("--skydive-prompt", metavar="TEXT", help="Skydive 任务提示词（隐含 --driver skydive）")
    ui.add_argument("--skydive-prompt-file", metavar="FILE", help="从文件读取 Skydive 提示词（优先于 --skydive-prompt，隐含 --driver skydive）")
    ui.add_argument("--skydive-timeout", type=int, metavar="SECONDS", help="Skydive 等待结构化报告的超时秒数，30–1800")
    ui.add_argument("--koto-prompt", metavar="TEXT", help="Koto 任务提示词（隐含 --driver koto）")
    ui.add_argument("--koto-prompt-file", metavar="FILE", help="从文件读取 Koto 提示词（优先于 --koto-prompt，隐含 --driver koto）")
    ui.add_argument("--koto-url", metavar="URL", help="Koto 回环地址，覆盖 HFLOW_KOTO_URL")
    ui.add_argument("--koto-target-app", metavar="APP", help="Koto 目标桌面应用名称")
    ui.add_argument("--koto-max-turns", type=int, metavar="N", help="Koto 最大回合数，1–200")
    ui.add_argument("--koto-timeout", type=int, metavar="SECONDS", help="Koto 等待结构化报告的超时秒数，30–1800")
    ui.add_argument("--koto-confirm-policy", choices=KOTO_CONFIRM_POLICIES, default=None, help="Koto 确认策略")
    ui.add_argument("--server-log", action="append", default=None, metavar="PATH", help="捕获期间关联的服务端日志文件，可重复；只取捕获窗口内新增内容")
    ui.add_argument("--server-log-command", metavar="CMD", help="捕获结束后执行的服务端日志命令，输出并入关联日志")
    ui.add_argument("--allow-remote", action="store_true")
    ui.add_argument("--skip-review", action="store_true")
    ui.add_argument("--required", action="store_true")
    ui.add_argument(
        "--ui-host", default=None,
        help="界面录像捕获主机：auto | local | <ssh 别名>，写入 policy.capture_host",
    )
    _json_option(ui)
    ui.set_defaults(func=cmd_ui_verify, ui_verify_action="run", required_run=False)
    actions = ui.add_subparsers(dest="ui_verify_action", required=False)

    show = actions.add_parser("show", help="查看最近一条 ui_visual 门禁", allow_abbrev=False)
    show.add_argument("--run", metavar="ID")
    show.add_argument("--repo", metavar="PATH")
    opened = show.add_mutually_exclusive_group()
    opened.add_argument("--open", action="store_true", help="打开带录像的只读面板")
    opened.add_argument("--no-open", action="store_true")
    show.add_argument("--idle-timeout", type=int, default=0, metavar="SECONDS")
    _json_option(show)
    show.set_defaults(func=cmd_ui_verify, required_run=False)

    waive = actions.add_parser("waive", help="记录人工放行的 ui_visual 判决", allow_abbrev=False)
    waive.add_argument("--run", required=True, metavar="ID")
    waive.add_argument("--reason", required=True)
    waive.add_argument("--sha", default="", help="放行所绑定的 subject SHA，默认沿用最近一条")
    _json_option(waive)
    waive.set_defaults(func=cmd_ui_verify, required_run=True)


def _prune_subparser(sub) -> None:
    prune_cmd = sub.add_parser("prune", help="计划或清理过期 UI 草稿、录像媒体和临时目录", allow_abbrev=False)
    prune_cmd.add_argument("--days", type=float, default=7.0, help="媒体保留天数，默认 7")
    prune_cmd.add_argument("--max-mb", type=float, default=500.0, help="媒体总量上限（MB），默认 500")
    prune_cmd.add_argument("--tmp-hours", type=float, default=24.0, help="临时目录最大年龄（小时），默认 24")
    prune_cmd.add_argument(
        "--rule-evidence-days",
        type=float,
        default=7.0,
        help="规则评估产物（rule-evidence）保留天数，默认 7",
    )
    prune_cmd.add_argument(
        "--rule-evidence-max-mb",
        type=float,
        default=1024.0,
        help="规则评估产物（rule-evidence）总量上限（MB），默认 1024",
    )
    prune_cmd.add_argument("--apply", action="store_true", help="执行删除；省略时只打印 dry-run 计划")
    prune_cmd.add_argument("--no-tmp", action="store_true", help="不扫描临时目录")
    prune_cmd.add_argument("--no-media", action="store_true", help="不回收录像媒体")
    prune_cmd.add_argument("--no-scratch", action="store_true", help="不回收 run 的 ui-verify 草稿")
    prune_cmd.add_argument(
        "--no-rule-evidence",
        action="store_true",
        help="不回收 rule-evidence 规则评估产物与临时快照",
    )
    prune_cmd.add_argument("--no-terminals", action="store_true", help="不回收已结束或失联 run 的孤儿 worker 终端")
    prune_cmd.add_argument("--retro-days", type=float, default=30.0, help="复盘包保留天数，默认 30")
    prune_cmd.add_argument(
        "--awaiting-closeout-days",
        type=float,
        default=14.0,
        help="等待收尾（awaiting_closeout）run 的保护期（天），默认 14；超期后允许安全回收已合并/无修改资源",
    )
    prune_cmd.add_argument("--no-evolve", action="store_true", help="不回收过期演进审查产物与备份")
    finished_scope = prune_cmd.add_mutually_exclusive_group()
    finished_scope.add_argument(
        "--no-finished-terminals",
        action="store_true",
        help="跳过已结束的 hf-* Herdr 终端清理（不调用 hc rm）",
    )
    finished_scope.add_argument(
        "--all-finished-terminals",
        action="store_true",
        help="额外清理非 hf-* 的已结束 Herdr 终端（默认只清理已结束的 hf-*）",
    )
    _json_option(prune_cmd)
    prune_cmd.set_defaults(func=cmd_prune)


def _agy_switch_subparser(sub) -> None:
    parser = sub.add_parser(
        "agy-switch",
        help="官方合规切换 Antigravity CLI 账号并无缝批量重载本机 Herdr agy 会话",
        allow_abbrev=False,
    )
    parser.add_argument(
        "-f", "--force", action="store_true",
        help="在 /quit 与 Ctrl+C 超时后允许回退 SIGTERM 退出卡住的 agy 进程",
    )
    parser.add_argument(
        "--reload-only", action="store_true",
        help="跳过登出/登录，仅批量 quit 并恢复本机 Herdr 中的 agy 会话",
    )
    parser.add_argument(
        "--no-reload", action="store_true",
        help="仅执行官方 agy 切号，不重载 Herdr 会话",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="仅扫描并输出切号与重载计划，不登出、不登录、不向终端发指令",
    )
    parser.add_argument(
        "--include-working", action="store_true",
        help="一并中断并重载处于 working 状态的本机 Herdr agy 终端（仍跳过 blocked/hf-*/自身）",
    )
    parser.add_argument(
        "--continue-only", action="store_true",
        help="全部统一用 agy -c 恢复，不优先按进程会话 UUID 使用 agy -r <uuid>",
    )
    parser.add_argument(
        "--browser", action="store_true",
        help="登录时使用默认浏览器流程（不传 --no-browser）",
    )
    parser.add_argument(
        "--terminal", action="append", default=None, dest="terminals", metavar="ADDR",
        help="仅重载指定 Herdr 终端地址（可重复或逗号分隔）",
    )
    parser.add_argument(
        "--quit-timeout", type=float, default=agy_switch.DEFAULT_QUIT_TIMEOUT_SECS,
        help="等待 /quit 与 Ctrl+C 退出的秒数",
    )
    parser.add_argument(
        "--resume-timeout", type=float, default=agy_switch.DEFAULT_RESUME_TIMEOUT_SECS,
        help="等待 agy 恢复就绪的秒数",
    )
    parser.add_argument(
        "--concurrency", type=int, default=agy_switch.DEFAULT_CONCURRENCY,
        help="并行重载的终端数（1 到 32）",
    )
    _json_option(parser)
    parser.set_defaults(func=cmd_agy_switch)


class _RedactingArgumentParser(argparse.ArgumentParser):
    """Keep argparse errors from echoing webhook URLs or embedded credentials."""

    def error(self, message: str) -> None:
        super().error(config_ui._redact_config_error(message))


def build_parser() -> argparse.ArgumentParser:
    parser = _RedactingArgumentParser(
        prog="hflow", description=f"Herdr Flow v{HFLOW_VERSION}", allow_abbrev=False,
    )
    parser.add_argument("-C", "--cwd", help="切换目标仓库目录")
    parser.add_argument("--version", action="version", version=f"hflow {HFLOW_VERSION}")
    sub = parser.add_subparsers(dest="cmd", required=True)
    v1_driver.register_v1_subcommands(sub, include_status=False, include_wait=False)
    _run_options(sub.add_parser("run", help="执行一个多 Agent run"), None)
    shortcut_help = {
        "race": "赛马队形：同基线异构多路试探择优 Best",
        "relay": "接力队形：跨会话 Next 检查点无缝续跑",
        "pair": "结对队形：双会话高频 @提及 互评攻坚",
        "decompose": "拆解队形：契约桩先行 + DAG 依赖分片汇总",
        "audit": "审计队形：冻结 SHA 只读盲审与判决比对",
    }
    for mode in SHORTCUT_MODES:
        _run_options(sub.add_parser(mode, help=shortcut_help[mode]), mode)

    wait = sub.add_parser("wait", help="等待 run 事件或 v1 批次")
    _data_options(wait)
    wait.add_argument("--for", dest="for_event")
    wait.add_argument("--after", type=int, default=0, metavar="SEQ")
    wait.add_argument("--task")
    wait.add_argument("--to")
    wait.add_argument("--subject-sha")
    wait.add_argument("--quorum", type=int, default=1)
    wait.add_argument("--any", dest="wait_any", action="store_true")
    wait.add_argument("--timeout", type=float)
    wait.add_argument("--heterogeneous", action="store_true")
    wait.add_argument("--decision", choices=VERDICT_DECISIONS)
    wait.add_argument("--batch")
    wait.add_argument("--no-auto-trust", action="store_true")
    wait.add_argument("--verify")
    wait.add_argument("--no-verify", action="store_true")
    wait.add_argument("-j", "--job", action="append")
    wait.add_argument("--heartbeat", type=int, default=v1_driver.DEFAULT_HEARTBEAT_SEC)
    wait.add_argument("--no-auto-nudge", action="store_true")
    wait.add_argument("--no-auto-failover", action="store_true", help="批次等待时不自动切换 runner")
    wait.add_argument("--idle-nudge", type=int, default=v1_driver.DEFAULT_IDLE_NUDGE_SEC)
    wait.add_argument("--idle-settle", type=int, default=v1_driver.DEFAULT_IDLE_SETTLE_SEC)
    wait.set_defaults(func=cmd_wait)

    status = sub.add_parser("status", help="查看 run 状态或 v1 批次")
    _data_options(status)
    status.add_argument("--runs", action="store_true", help="列出最近的 run")
    status.add_argument("--batch")
    status.set_defaults(func=cmd_status)
    _data_subparsers(sub)
    _research_subparser(sub)
    _viz_subparsers(sub)
    _models_subparsers(sub)
    _executors_subparsers(sub)
    _rules_and_config_subparsers(sub)
    _selftest_and_evolve_subparsers(sub)
    _retro_subparser(sub)
    _sound_subparser(sub)

    closeout = sub.add_parser("closeout", help="计划或执行收尾")
    for option in ("run", "repo", "work-dir", "branch", "target", "task-id", "project", "title"):
        closeout.add_argument(f"--{option}")
    for option in ("apply", "protected", "auto-push", "no-cleanup"):
        closeout.add_argument(f"--{option}", action="store_true")
    _json_option(closeout, events=True)
    closeout.set_defaults(func=cmd_closeout)

    stop_cmd = sub.add_parser("stop", help="停止单个 v3 run 并安全回收资源", allow_abbrev=False)
    stop_cmd.add_argument("--run", required=True, metavar="ID")
    stop_cmd.add_argument("--apply", action="store_true", help="执行停止与资源回收；默认仅预览")
    stop_cmd.add_argument("--discard-unmerged", action="store_true", help="明确允许丢弃 worktree 中独有提交")
    stop_cmd.add_argument("--keep-git", action="store_true", help="跳过 Git worktree/branch 回收")
    stop_cmd.add_argument("--reason", default="stopped_by_operator")
    stop_cmd.add_argument("--json", action="store_true")
    stop_cmd.set_defaults(func=cmd_stop)

    deliver_cmd = sub.add_parser("deliver", help="按 Release Judge 与仓库落地标准自主交付", allow_abbrev=False)
    for option in ("run", "repo", "work-dir", "branch", "target", "delivery-id"):
        deliver_cmd.add_argument(f"--{option}")
    deliver_cmd.add_argument("--autonomy", choices=DELIVERY_AUTONOMY_OPTIONS)
    deliver_cmd.add_argument("--delivery-target", choices=DELIVERY_TARGETS)
    deliver_cmd.add_argument(
        "--judge-timeout", type=int, default=None,
        help="覆盖本次 Release Judge 超时秒数（30-1800）",
    )
    deliver_cmd.add_argument("--plan", action="store_true", help="只计划，不改 git 或远端")
    deliver_cmd.add_argument(
        "--resume", nargs="?", const="__latest__", default="", metavar="DELIVERY_ID",
        help="从已有 delivery 记录续跑（可省略 ID 以续跑最新记录）",
    )
    deliver_cmd.add_argument("--approve", action="store_true", help="人工已批准，跳过裁判阻断")
    deliver_cmd.add_argument("--no-inbox", action="store_true", help="本次不发送 Inbox 升级卡片")
    deliver_cmd.add_argument("--list", action="store_true", help="列出 delivery 记录并自动收敛过期 judging 状态")
    deliver_cmd.add_argument("--status", default="", help="配合 --list / --dismiss-stale 按状态筛选，支持逗号分隔")
    deliver_cmd.add_argument(
        "--dismiss", default="", metavar="DELIVERY_ID", action=_FlaggedStringAction,
        help="将指定未完成 delivery 标记为 cancelled",
    )
    deliver_cmd.add_argument("--dismiss-stale", action="store_true", help="批量归档未完成的历史 delivery（配合 --plan 预览）")
    deliver_cmd.add_argument(
        "--older-than-hours", type=float, default=0.0,
        help="配合 --dismiss-stale 仅处理超过指定小时数的记录",
    )
    deliver_cmd.add_argument("--reason", default="", help="配合 --dismiss / --dismiss-stale 记录原因")
    _json_option(deliver_cmd, events=True)
    deliver_cmd.set_defaults(func=cmd_deliver, required_run=False)
    _prune_subparser(sub)
    _agy_switch_subparser(sub)
    _ui_verify_subparser(sub)

    nodes = sub.add_parser("nodes", help="探测纳管主机")
    nodes.add_argument("--probe", action="store_true", default=True)
    _json_option(nodes)
    nodes.set_defaults(func=cmd_nodes)
    sync = sub.add_parser("sync-nodes", help="同步 hflow 到远端主机")
    sync.add_argument("--hosts", nargs="+")
    _json_option(sync)
    sync.set_defaults(func=cmd_sync_nodes)
    _compute_subparser(sub)
    _verify_subparser(sub)
    version = sub.add_parser("version", help="显示 hflow 版本")
    _json_option(version)
    version.set_defaults(func=cmd_version)
    return parser


def _read_text(path: str) -> str:
    return Path(path).expanduser().read_text(encoding="utf-8")


def _json_file(path: str) -> Any:
    return json.loads(_read_text(path))


def _object(data: Any) -> dict:
    if not isinstance(data, dict):
        raise ValueError("需要 JSON 对象")
    return data


def _csv(values: list[str] | None) -> list[str]:
    return [value.strip() for raw in values or [] for value in raw.split(",") if value.strip()]


_COMPUTE_TOOLS = ("python3", "node", "docker", "playwright", "ffmpeg", "gui", "gpu", "wsl")
_COMPUTE_HOST = re.compile(r"[A-Za-z0-9_*:?][A-Za-z0-9_*.:?@-]{0,127}\Z")


def _compute_subparser(sub) -> None:
    compute = sub.add_parser("compute", help="管理远程计算池：列出、体检、执行、开关与清理缓存", allow_abbrev=False)
    actions = compute.add_subparsers(dest="compute_action", required=True)
    listing = actions.add_parser("list", help="列出计算池节点及在线、架构、WSL、槽位与能力", allow_abbrev=False)
    _json_option(listing)
    doctor = actions.add_parser("doctor", help="探测计算节点工具链、空闲资源与就绪问题", allow_abbrev=False)
    doctor.add_argument("--notify-sre", action="store_true", help="将真实故障节点尽力上报到 SRE Webhook")
    _json_option(doctor)
    run = actions.add_parser("run", help="在计算池上执行命令；--shards>1 或 auto 时分片", allow_abbrev=False)
    run.add_argument("--repo", required=True, help="要同步并执行的仓库目录")
    run.add_argument("--host", default="auto", help="auto | local | <ssh 别名>")
    run.add_argument("--require", default="", help="所需能力，逗号分隔")
    run.add_argument("--shards", nargs="?", const="auto", default=None, help="分片数，或 auto")
    run.add_argument("--no-cache", action="store_true", help="本次结果不标记为可缓存")
    run.add_argument("--timeout", type=int, help="命令超时秒数")
    run.add_argument("--command", help="要执行的命令字符串")
    run.add_argument("command_args", nargs="*", help="放在 -- 之后的命令参数")
    _json_option(run)
    enable = actions.add_parser("enable", help="启用计算池并写入 $HFLOW_HOME/config.json", allow_abbrev=False)
    enable.add_argument("--hosts", help="允许的主机，逗号分隔")
    enable.add_argument("--exclude", help="排除的主机，逗号分隔")
    enable.add_argument("--mode", choices=("auto", "remote"))
    enable.add_argument("--ui-host", help="界面捕获主机：auto | local | <别名>")
    enable.add_argument("--verify-host", help="验证主机：auto | local | <别名>")
    enable.add_argument("--max-slots", help="host=N,... 槽位上限")
    _json_option(enable)
    disable = actions.add_parser("disable", help="关闭计算池并写回 config.json", allow_abbrev=False)
    _json_option(disable)
    clear = actions.add_parser("clear-cache", help="清理账本中的 verify_cache", allow_abbrev=False)
    clear.add_argument("--repo", help="只删除该仓库路径的缓存；省略则清空全部")
    _json_option(clear)
    test_sre = actions.add_parser("test-sre", help="向 SRE Webhook 发送一条连通性测试告警", allow_abbrev=False)
    test_sre.add_argument("--host", default="", help="主机别名，默认 local")
    _json_option(test_sre)
    for parser in (listing, doctor, run, enable, disable, clear, test_sre):
        parser.set_defaults(func=cmd_compute)


def _verify_subparser(sub) -> None:
    verify = sub.add_parser("verify", help="在本机或计算池上执行验证命令", allow_abbrev=False)
    verify.add_argument("--repo", default=".", help="验证工作目录，默认当前目录")
    verify.add_argument("--host", default="", help="转发为 verify_host：auto | local | <别名>")
    verify.add_argument("--no-cache", action="store_true", help="不读取验证缓存")
    verify.add_argument("--shards", nargs="?", const="auto", default=None, help="分片验证；1 表示关闭，auto 或 N>1 表示开启")
    verify.add_argument("--command", help="验证命令字符串")
    verify.add_argument("command_args", nargs="*", help="放在 -- 之后的命令参数")
    _json_option(verify)
    verify.set_defaults(func=cmd_verify)


def _normalize_compute_endpoint(value: str, flag: str, *, allow_empty: bool = False) -> str:
    text = str(value).strip()
    if not text:
        if allow_empty:
            return ""
        raise ValueError(f"{flag} 不能为空")
    lowered = text.lower()
    if lowered in {"auto", "local"}:
        return lowered
    if not _COMPUTE_HOST.fullmatch(text):
        raise ValueError(f"无效的 {flag}: {value!r}")
    return text


def _optional_host_csv(value: str | None) -> list[str] | None:
    if value is None:
        return None
    return list(dict.fromkeys(part.strip() for part in value.split(",") if part.strip()))


def _parse_max_slots_arg(value: str | None) -> dict[str, int] | None:
    if value is None:
        return None
    slots: dict[str, int] = {}
    parts = [part.strip() for part in value.split(",") if part.strip()]
    if not parts:
        raise ValueError("--max-slots 至少需要一项 host=N")
    for part in parts:
        host, separator, raw = part.partition("=")
        host = host.strip()
        if not separator or not host or not raw.strip().isdigit():
            raise ValueError(f"无效的 --max-slots: {part}（需要 host=N）")
        number = int(raw)
        if not 1 <= number <= MAX_CONCURRENT_JOBS:
            raise ValueError(f"--max-slots 的 N 必须是 1–{MAX_CONCURRENT_JOBS} 的整数")
        slots[host] = number
    return slots


def _shard_limit(raw: str | None) -> int | None:
    """None 表示沿用调用方默认；0 表示 auto；正整数为分片上限。"""
    if raw is None:
        return None
    text = str(raw).strip().lower()
    if text in {"auto", ""}:
        return 0
    if not text.isdigit():
        raise ValueError("--shards 必须是 1–64 的整数或 auto")
    count = int(text)
    if not 1 <= count <= 64:
        raise ValueError("--shards 必须是 1–64 的整数或 auto")
    return count


def _command_text(args: argparse.Namespace) -> str:
    explicit = str(getattr(args, "command", None) or "").strip()
    tail = [str(part) for part in (getattr(args, "command_args", None) or [])]
    if explicit and tail:
        raise ValueError("请只使用 --command 或 -- <command> 其中一种")
    if explicit:
        return explicit
    if tail:
        return shlex.join(tail)
    raise ValueError("请指定要执行的命令（--command 或 -- <command...>）")


def _compute_settings_payload(args: argparse.Namespace, *, enabled: bool | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    if enabled is not None:
        payload["enabled"] = enabled
    elif getattr(args, "enable", False):
        payload["enabled"] = True
    elif getattr(args, "disable", False):
        payload["enabled"] = False
    mode = getattr(args, "mode", None)
    if mode:
        payload["mode"] = mode
    hosts = _optional_host_csv(getattr(args, "hosts", None))
    if hosts is not None:
        payload["hosts"] = hosts
    exclude = _optional_host_csv(getattr(args, "exclude", None))
    if exclude is not None:
        payload["exclude_hosts"] = exclude
    slots = _parse_max_slots_arg(getattr(args, "max_slots", None))
    if slots is not None:
        payload["max_slots"] = slots
    ui_host = getattr(args, "ui_host", None)
    if ui_host is not None:
        payload["ui_host"] = _normalize_compute_endpoint(ui_host, "--ui-host")
    verify_host = getattr(args, "verify_host", None)
    if verify_host is not None:
        payload["verify_host"] = _normalize_compute_endpoint(verify_host, "--verify-host", allow_empty=True)
    if getattr(args, "shard_verify", None) is not None:
        payload["shard_verify"] = bool(args.shard_verify)
    if getattr(args, "cache", None) is not None:
        payload["verify_cache_enabled"] = bool(args.cache)
    if getattr(args, "fallback_local", None) is not None:
        payload["fallback_local"] = bool(args.fallback_local)
    if not payload:
        raise ValueError(
            "请指定 --enable/--disable、--mode、--hosts、--exclude、--max-slots、"
            "--ui-host、--verify-host、--shard-verify、--cache 或 --fallback-local"
        )
    return payload


def _save_compute_settings(payload: dict[str, Any]) -> dict[str, Any]:
    return config_ui.apply_config_mutation("set_compute_pool", payload)


def _output(args: argparse.Namespace, data: Any, human: str | None = None) -> None:
    if args.json or human is None:
        print(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        print(human)


_DELIVER_TERMINAL_STATUSES = frozenset({"delivered", "failed", "needs_human", "aborted"})


def _evolve_plan_flags(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--plan", action="store_true", help="只预览，不落地变更")
    parser.add_argument("--dry-run", action="store_true", help="同 --plan，只预览不落地")


def _evolve_wants_plan(args: argparse.Namespace) -> bool:
    return bool(getattr(args, "plan", False) or getattr(args, "dry_run", False))


def _evolve_call(fn: Any, *args: Any, default: Any = None, **kwargs: Any) -> Any:
    try:
        return fn(*args, **kwargs)
    except Exception:
        return default


def _evolve_proposal_bundle(ledger: Ledger, *, include_all: bool = False) -> dict[str, Any]:
    data = _evolve_call(evolve_loop.list_proposals, ledger, include_all=include_all, default={})
    if isinstance(data, list):
        return {"proposals": data, "lessons": [], "reviews_summary": {}, "_raw": {"proposals": data}}
    if not isinstance(data, dict):
        return {"proposals": [], "lessons": [], "reviews_summary": {}, "_raw": {}}
    proposals = data.get("proposals")
    if not isinstance(proposals, list):
        proposals = []
    lessons = data.get("lessons")
    if lessons is None:
        lessons = []
    reviews_summary = data.get("reviews_summary")
    if reviews_summary is None:
        reviews_summary = data.get("summary") if isinstance(data.get("summary"), dict) else {}
    return {
        "proposals": proposals,
        "lessons": lessons,
        "reviews_summary": reviews_summary,
        "_raw": data,
    }


def _render_proposals_human(bundle: dict[str, Any]) -> str:
    raw = bundle.get("_raw") if isinstance(bundle.get("_raw"), dict) else dict(bundle)
    rendered = _evolve_call(evolve_loop.render_proposals_terminal, raw, default="")
    if rendered:
        return str(rendered)
    proposals = bundle.get("proposals") or []
    if not proposals:
        return ""
    lines = [f"Proposals ({len(proposals)}):"]
    for item in proposals:
        if not isinstance(item, dict):
            lines.append(f"  {item}")
            continue
        pid = item.get("proposal_id") or item.get("id") or "?"
        status = item.get("status") or ""
        summary = item.get("summary") or item.get("title") or ""
        lines.append(f"  {pid} [{status}] {summary}".rstrip())
    return "\n".join(lines)


def _render_proposal_detail_human(data: Any) -> str:
    rendered = _evolve_call(evolve_loop.render_proposal_detail_terminal, data if isinstance(data, dict) else {}, default="")
    if rendered:
        return str(rendered)
    if isinstance(data, dict):
        pid = data.get("proposal_id") or data.get("id") or ""
        status = data.get("status") or ""
        summary = data.get("summary") or data.get("title") or ""
        text = f"{pid} [{status}] {summary}".strip()
        return text or json.dumps(data, ensure_ascii=False, indent=2, default=str)
    return str(data)


def _evolve_result_exit(result: Any) -> int:
    if isinstance(result, dict) and "ok" in result and not result.get("ok"):
        return EXIT_FAILED
    return EXIT_OK


def _evolve_stderr(message: str) -> None:
    print(message, file=sys.stderr)


def _maybe_post_run_review(ledger: Ledger | None, **kwargs: Any) -> None:
    try:
        evolve_loop.maybe_run_post_run_review(
            ledger if ledger is not None else Ledger(),
            stderr_fn=_evolve_stderr,
            **kwargs,
        )
    except Exception:
        # Never fail the parent command or write to stdout; hook diagnostics use stderr_fn.
        return


def _maybe_play_completion_sound(**kwargs: Any) -> None:
    try:
        notify_sound.maybe_play_completion_sound(
            stderr_fn=_evolve_stderr,
            **kwargs,
        )
    except Exception:
        # Never fail the parent command or write to stdout; hook diagnostics use stderr_fn.
        return


def _sound_subparser(sub) -> None:
    sound_parser = sub.add_parser("sound", help="播放任务完成提示音（供多 Wave 终局兜底调用）", allow_abbrev=False)
    ssub = sound_parser.add_subparsers(dest="action", required=True)
    play = ssub.add_parser("play", help="播放当前配置的提示音（默认遵守 HFLOW_SOUND=0 与 CI 静音）", allow_abbrev=False)
    play.add_argument("--sound", choices=SOUND_PRESETS, help="临时覆盖内置音效预设")
    play.add_argument("--file", dest="custom_file", help="临时覆盖自定义音频文件路径")
    play.add_argument("--force", action="store_true", help="忽略禁用、CI 与静音环境变量强制播放")
    _json_option(play)
    play.set_defaults(func=cmd_sound)


def _parse_cli_sound_triggers(raw: str) -> list[str]:
    text = raw.strip().lower()
    if text in ("none", "off", ""):
        return []
    deduped: list[str] = []
    invalid: list[str] = []
    for part in text.split(","):
        item = part.strip()
        if not item:
            continue
        if item not in SOUND_TRIGGERS:
            invalid.append(item)
        elif item not in deduped:
            deduped.append(item)
    if invalid:
        raise ValueError(
            f"无效的 --triggers 值: {', '.join(invalid)}（可选: {', '.join(SOUND_TRIGGERS)} 或 none）"
        )
    return deduped


def cmd_sound(args: argparse.Namespace) -> int:
    action = getattr(args, "action", "play")
    if action != "play":
        raise ValueError(f"未知 sound 子命令: {action}")
    config_override: dict[str, Any] | None = None
    env_override: dict[str, str] | None = None
    if args.sound is not None or args.custom_file is not None:
        env_override = dict(os.environ)
        user_cfg = load_user_config()
        settings = sound_config(user_cfg, env=env_override)
        if args.sound is not None:
            settings.update(sound=args.sound, custom_file="")
        if args.custom_file is not None:
            settings["custom_file"] = args.custom_file
        config_override = {**user_cfg, "sound": settings}
        env_override.pop("HFLOW_SOUND_FILE", None)
    sound_result = notify_sound.maybe_play_completion_sound(
        origin="cli_play",
        trigger="manual",
        terminal_status="completed",
        cooldown_secs=0.0,
        force=bool(args.force),
        config=config_override,
        env=env_override,
        stderr_fn=_evolve_stderr,
    )
    if not isinstance(sound_result, dict):
        sound_result = {}
    played = bool(sound_result.get("played"))
    reason = str(sound_result.get("reason") or "-")
    benign_suppressed = (not args.force) and reason in {"disabled", "ci", "worker", "selftest", "dry_run"}
    ok = played or benign_suppressed
    payload = {"ok": ok, "action": "sound_play", "sound_result": sound_result}
    human = (
        f"sound play played={str(played).lower()} "
        f"sound={sound_result.get('sound') or '-'} "
        f"player={sound_result.get('player') or '-'} "
        f"reason={reason}"
    )
    _output(args, payload, human)
    return EXIT_OK if ok else EXIT_FAILED


def _prune_policy_from_args(args: argparse.Namespace) -> prune.PrunePolicy:
    kwargs: dict[str, Any] = dict(
        max_age_days=args.days,
        max_total_mb=args.max_mb,
        tmp_max_age_hours=args.tmp_hours,
        include_tmp=not args.no_tmp,
        include_media=not args.no_media,
        include_scratch=not args.no_scratch,
        include_terminals=not args.no_terminals,
        dry_run=not args.apply,
        include_finished_terminals=not args.no_finished_terminals,
        include_all_finished_terminals=bool(args.all_finished_terminals),
        include_rule_evidence=not args.no_rule_evidence,
        rule_evidence_max_age_days=args.rule_evidence_days,
        rule_evidence_max_total_mb=args.rule_evidence_max_mb,
    )
    extra = {
        "include_evolve": not bool(getattr(args, "no_evolve", False)),
        "retro_max_age_days": float(getattr(args, "retro_days", 30.0)),
        "awaiting_closeout_max_age_days": float(getattr(args, "awaiting_closeout_days", 14.0)),
    }
    allowed = {item.name for item in fields(prune.PrunePolicy)}
    for key, value in extra.items():
        if key in allowed:
            kwargs[key] = value
    return prune.PrunePolicy(**kwargs)


_SRE_SECRET_KEYS = frozenset({"token", "webhook_token", "secret", "password", "bearer", "authorization"})


def _parse_sre_node_map_updates(raw_items: list[str] | None, *, clear: bool) -> dict[str, str] | None:
    """Merge alias=target pairs onto the current map, or onto {} when clearing."""
    if not raw_items and not clear:
        return None
    merged: dict[str, str] = {}
    if not clear:
        current = sre_webhook_config().get("node_map") or {}
        if isinstance(current, dict):
            merged = {str(key): str(value) for key, value in current.items()}
    for raw in raw_items or []:
        items = [part.strip() for part in str(raw).split(",") if part.strip()]
        if not items:
            raise ValueError("--node-map 需要非空的 alias=target 项")
        for item in items:
            if "=" not in item:
                raise ValueError(f"--node-map 项必须包含 '=': {item!r}")
            alias, _, target = item.partition("=")
            alias, target = alias.strip(), target.strip()
            if not alias or not target:
                raise ValueError(f"--node-map 项的键和值都不能为空: {item!r}")
            merged[alias] = target
    return merged


def _sre_public_summary(source: dict[str, Any] | None = None) -> dict[str, Any]:
    if source is None:
        cfg = sre_webhook_config()
        source = {**cfg, "token_configured": bool(sre_bridge.resolve_sre_token(cfg))}
    summary = {
        key: value for key, value in source.items()
        if str(key).strip().lower() not in _SRE_SECRET_KEYS
    }
    if "token_configured" not in summary:
        cfg = sre_webhook_config()
        summary["token_configured"] = bool(sre_bridge.resolve_sre_token(cfg))
    return summary


def _sre_secret_texts() -> list[str]:
    token = sre_bridge.resolve_sre_token(sre_webhook_config())
    text = token.strip() if isinstance(token, str) else ""
    return [text] if len(text) >= 4 else []


def _emit_redacted(args: argparse.Namespace, data: Any, human: str | None) -> None:
    if args.json or human is None:
        rendered = json.dumps(data, ensure_ascii=False, indent=2)
    else:
        rendered = human
    for secret in _sre_secret_texts():
        rendered = rendered.replace(secret, "[REDACTED]")
    print(rendered)


def _format_sre_webhook(summary: dict[str, Any]) -> str:
    node_map = summary.get("node_map") or {}
    if isinstance(node_map, dict) and node_map:
        mapped = ",".join(f"{key}={value}" for key, value in node_map.items())
    else:
        mapped = "-"
    return (
        "sre_webhook "
        f"enabled={str(bool(summary.get('enabled'))).lower()} "
        f"url={summary.get('url') or '-'} "
        f"token_env={summary.get('token_env') or '-'} "
        f"token_file={summary.get('token_file') or '-'} "
        f"token_configured={str(bool(summary.get('token_configured'))).lower()} "
        f"timeout={summary.get('timeout_secs')}s "
        f"notify_on_doctor={str(bool(summary.get('notify_on_doctor'))).lower()} "
        f"node_map={mapped}"
    )


def _sre_settings_payload(args: argparse.Namespace) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    if getattr(args, "enable", False):
        payload["enabled"] = True
    elif getattr(args, "disable", False):
        payload["enabled"] = False
    if getattr(args, "url", None) is not None:
        payload["url"] = args.url
    if getattr(args, "token_env", None) is not None:
        payload["token_env"] = args.token_env
    if getattr(args, "token_file", None) is not None:
        payload["token_file"] = args.token_file
    if getattr(args, "timeout", None) is not None:
        payload["timeout_secs"] = args.timeout
    node_map = _parse_sre_node_map_updates(
        getattr(args, "node_map", None), clear=bool(getattr(args, "clear_node_map", False)),
    )
    if node_map is not None:
        payload["node_map"] = node_map
    notify = getattr(args, "notify_on_doctor", None)
    if notify is not None:
        payload["notify_on_doctor"] = notify
    return payload


def _cmd_config_set_sre(args: argparse.Namespace) -> int:
    try:
        return _apply_sre_settings(args)
    except ValueError as exc:
        raise ValueError(config_ui._redact_config_error(str(exc), getattr(args, "url", None))) from None


def _apply_sre_settings(args: argparse.Namespace) -> int:
    payload = _sre_settings_payload(args)
    if args.reset and payload:
        raise ValueError("--reset 不能与其它 SRE 选项同时使用")
    if args.reset:
        reply = config_ui.apply_config_mutation("reset_sre_webhook", {})
    elif payload:
        reply = config_ui.apply_config_mutation("set_sre_webhook", payload)
    else:
        summary = _sre_public_summary()
        _emit_redacted(args, summary, _format_sre_webhook(summary))
        return EXIT_OK
    summary = _sre_public_summary((reply.get("state") or {}).get("sre_webhook"))
    _emit_redacted(args, reply, "Saved " + _format_sre_webhook(summary))
    return EXIT_OK


def _call_with_signature(fn, /, *args, **kwargs):
    """Call `fn`, dropping kwargs the callee does not accept unless it has VAR_KEYWORD."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return fn(*args, **kwargs)
    var_kw = any(item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values())
    accepted = kwargs if var_kw else {key: value for key, value in kwargs.items() if key in params}
    return fn(*args, **accepted)


def _signature_accepts(fn, name: str) -> bool:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return True
    if any(item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values()):
        return True
    return name in params


def _ui_criteria(args: argparse.Namespace) -> list[str]:
    return [item.strip() for item in (getattr(args, "ui_criteria", None) or []) if str(item).strip()]


def _apply_run_ui_flags(raw: dict, args: argparse.Namespace) -> None:
    """Overlay run-level UI flags. Missing flags leave spec-file uiVerify untouched."""
    command = getattr(args, "ui_verify_command", None)
    mode = getattr(args, "ui_verify_mode", None)
    url = getattr(args, "ui_url", None)
    reviewer = getattr(args, "ui_reviewer", None)
    criteria = _ui_criteria(args)
    dual = bool(getattr(args, "ui_dual_review", False))
    ui_host = getattr(args, "ui_host", None)
    if command is None and mode is None and url is None and reviewer is None and not criteria and not dual and ui_host is None:
        return
    existing = raw.get("uiVerify", raw.get("ui_verify"))
    if isinstance(existing, dict):
        merged: dict[str, Any] = dict(existing)
    elif isinstance(existing, str):
        merged = {"recordCommand": existing}
    elif isinstance(existing, bool):
        merged = {"enabled": existing}
    else:
        merged = {}
    capture = False
    if command is not None:
        text = command.strip()
        lowered = text.lower()
        if lowered in UI_VERIFY_MODES and mode is None and url is None:
            mode = lowered
        elif text:
            merged["recordCommand"] = text
            capture = True
    if url is not None:
        merged["baseUrl"] = url
        capture = True
    if reviewer is not None:
        merged["reviewer"] = reviewer
    if criteria:
        merged["acceptanceCriteria"] = criteria
    if dual:
        merged["dualReview"] = True
    if ui_host is not None:
        merged["captureHost"] = _normalize_compute_endpoint(ui_host, "--ui-host")
    if mode is not None:
        merged["mode"] = mode
        merged["enabled"] = False if mode == "off" else True if mode == "always" else None
    elif capture:
        merged["mode"] = "always"
        merged["enabled"] = True
    raw["uiVerify"] = merged
    raw.pop("ui_verify", None)


def _run_spec(args: argparse.Namespace) -> ExecutionSpec:
    raw = _object(_json_file(args.spec_file)) if args.spec_file else {}
    supplied_prompt = args.prompt if args.prompt is not None else getattr(args, "positional_prompt", None)
    for field, value in {
        "formation": args.mode, "repoPath": args.repo, "project": args.project, "taskId": args.task_id,
        "title": args.title, "description": supplied_prompt, "complexity": args.complexity,
        "riskTier": args.risk_tier, "verifyCommand": args.verify, "fromNext": args.from_next,
        "isolation": args.isolation, "paths": _csv(args.paths) if args.paths else None,
        "criteria": args.criteria, "targetSha": args.target_sha, "mainlineVerdictRef": args.mainline_verdict,
        "incrementalFrom": getattr(args, "incremental_from", None),
        "priorVerdictRef": getattr(args, "prior_verdict", None),
        "postFormations": args.post_mode, "maxRelays": args.max_relays, "maxPairCycles": args.max_pair_cycles,
    }.items():
        if value is not None:
            raw[field] = value
    if args.hypothesis is not None:
        raw["hypotheses"] = [{"description": text} for text in args.hypothesis]
    if args.subtasks_file:
        subtasks = _json_file(args.subtasks_file)
        raw["subtasks"] = subtasks.get("tasks", subtasks.get("subtasks")) if isinstance(subtasks, dict) else subtasks
        if not isinstance(raw["subtasks"], list) or any(not isinstance(task, dict) for task in raw["subtasks"]):
            raise ValueError("--subtasks-file 必须包含任务对象列表")
    if args.dry_run:
        raw["dryRun"] = True
    if args.allow_same_family:
        raw["allowSameFamilyRace"] = True
    profile_arg = getattr(args, "profile", None)
    if getattr(args, "turbo", False) and profile_arg == "balanced":
        raise ValueError("--turbo 与 --profile balanced 不能同时使用")
    if getattr(args, "turbo", False):
        raw["profile"] = "turbo"
    elif profile_arg is not None:
        raw["profile"] = profile_arg

    qa = dict(raw.get("qaPolicy") or raw.get("qa_policy") or {})
    if args.risk_tier is not None:
        qa["riskTier"] = args.risk_tier
    elif not args.spec_file:
        qa["riskTier"] = "medium"
    if args.skip_audit:
        qa["skipAudit"] = True
    if args.max_fix_rounds is not None:
        qa["maxFixRounds"] = args.max_fix_rounds
    if getattr(args, "no_quota_failover", False):
        qa["enableQuotaFailover"] = False
    max_quota_failovers = getattr(args, "max_quota_failovers", None)
    if max_quota_failovers is not None:
        qa["maxQuotaFailovers"] = max(0, min(MAX_QUOTA_FAILOVERS, int(max_quota_failovers)))
    if qa:
        raw["qaPolicy"] = qa

    fleet = dict(raw.get("fleet") or {})
    for field, value in {"targetHost": args.host, "gitHubHost": args.git_hub_host, "pinnedRunner": args.runner}.items():
        if value is not None:
            fleet[field] = value
    raw["fleet"] = fleet

    closeout = dict(raw.get("closeoutPolicy") or raw.get("closeout_policy") or {})
    if args.auto_closeout and closeout.get("mode") in (None, "manual"):
        closeout["mode"] = "auto_merge"
    if args.protected:
        closeout["protectedRepo"] = True
        closeout["mode"] = "open_pr"
    if args.auto_push:
        closeout["autoPush"] = True
    if closeout:
        if not args.spec_file:
            closeout.setdefault("mode", "manual")
        raw["closeoutPolicy"] = closeout
    _apply_run_ui_flags(raw, args)
    if getattr(args, "view", None) is not None:
        raw["view"] = args.view
    repo = Path(raw.get("repoPath", raw.get("repo_path", "."))).expanduser().resolve()
    if getattr(args, "research_dir", None) is not None:
        workspace = research._resolve_workspace_root(repo)
        relative_dir = research._resolve_cli_research_dir(args.research_dir, workspace, allow_absolute=True)
        research.verify_contained_dir_nofollow(workspace, relative_dir)
        raw["researchDir"] = relative_dir
    raw["repoPath"] = str(repo)
    if not args.spec_file:
        raw.setdefault("project", repo.name)
        raw.setdefault("taskId", new_id("cli"))
        raw.setdefault("title", (supplied_prompt or "").splitlines()[0] if supplied_prompt else "CLI Execution Task")
    spec = ExecutionSpec.from_dict(raw, strict_formation=not args.spec_file)
    spec = replace(spec, delivery=_overlay_delivery(
        spec.delivery,
        autonomy=getattr(args, "delivery", None),
        target=getattr(args, "delivery_target", None),
    ))
    spec, _ = repo_rules.enrich_execution_spec(spec)
    max_concurrent = getattr(args, "max_concurrent", None)
    if max_concurrent is not None:
        clamped = max(1, min(MAX_CONCURRENT_JOBS, int(max_concurrent)))
        limits = dict(spec.fleet.machine_concurrency)
        limits["local"] = clamped
        spec = replace(
            spec,
            fleet=replace(
                spec.fleet,
                default_max_concurrent=clamped,
                machine_concurrency=limits,
                local_max_concurrent_override=clamped,
            ),
        )
    return spec


def _spec_from_args(args: argparse.Namespace) -> ExecutionSpec:
    return _run_spec(args)


def _overlay_delivery(policy: DeliveryPolicy, **updates: Any) -> DeliveryPolicy:
    """Merge explicit CLI delivery fields onto a policy without dropping other explicit fields."""
    present = {key: value for key, value in updates.items() if value is not None}
    if not present:
        return policy
    data: dict[str, Any] = {}
    raw = policy.to_dict()
    for key in policy.explicit_fields():
        if key in raw:
            data[key] = raw[key]
    if policy.reuse_qa_verdict is not None and "reuse_qa_verdict" not in data:
        data["reuse_qa_verdict"] = policy.reuse_qa_verdict
    if policy.source_pack and "source_pack" not in data:
        data["source_pack"] = policy.source_pack
    data.update(present)
    return DeliveryPolicy.from_dict(data)


def _format_needs_human_triage(triage: Mapping[str, Any]) -> str:
    if not isinstance(triage, Mapping) or not triage or triage.get("required") is False:
        return ""
    lines = ["=== NEEDS HUMAN TRIAGE (early stop) ==="]
    reason = str(triage.get("reason") or "").strip()
    if reason:
        lines.append(f"Reason: {reason}")
    round_idx = triage.get("round")
    if round_idx is not None:
        lines.append(f"Round: {round_idx}")
    streak = triage.get("consecutive_non_converging")
    if streak is not None:
        lines.append(f"Consecutive non-converging: {streak}")
    subject_sha = str(triage.get("subject_sha") or "").strip()
    if subject_sha:
        lines.append(f"Subject SHA: {subject_sha}")
    prior_verdict_id = str(triage.get("prior_verdict_id") or "").strip()
    if prior_verdict_id:
        lines.append(f"Prior verdict: {prior_verdict_id}")
    incremental_from = str(triage.get("incremental_from") or "").strip()
    if incremental_from:
        lines.append(f"Incremental from: {incremental_from}")
    score = triage.get("score")
    prior_score = triage.get("prior_score")
    if prior_score is not None and score is not None:
        lines.append(f"Score: {prior_score} -> {score}")
    elif score is not None:
        lines.append(f"Score: {score}")
    elif prior_score is not None:
        lines.append(f"Prior score: {prior_score}")
    for heading, key in (
        ("Blocking defects:", "blocking_defects"),
        ("Advisory defects:", "advisory_defects"),
        ("Suggested actions:", "suggested_actions"),
    ):
        raw_items = triage.get(key)
        if isinstance(raw_items, (list, tuple)):
            items = [str(item).strip() for item in raw_items if item is not None and str(item).strip()]
            if items:
                lines.append(heading)
                lines.extend(f"  - {item}" for item in items)
    return "\n".join(lines)


def _format_run_notices(summary: Mapping[str, Any]) -> str:
    if not isinstance(summary, Mapping):
        return ""
    sections: list[str] = []
    qa = summary.get("qa")
    qa_map = qa if isinstance(qa, Mapping) else {}
    last_verdict = qa_map.get("last_verdict")
    last_verdict_map = last_verdict if isinstance(last_verdict, Mapping) else {}
    audit = summary.get("audit")
    audit_map = audit if isinstance(audit, Mapping) else {}

    for candidate in (
        summary.get("needs_human_triage"),
        qa_map.get("needs_human_triage"),
        last_verdict_map.get("needs_human_triage"),
        audit_map.get("needs_human_triage"),
    ):
        if isinstance(candidate, Mapping) and candidate:
            rendered = _format_needs_human_triage(candidate)
            if rendered:
                sections.append(rendered)
                break

    seen_warnings: set[str] = set()
    for raw_warning in (
        summary.get("diff_warning"),
        audit_map.get("diff_warning"),
        last_verdict_map.get("diff_warning"),
    ):
        if isinstance(raw_warning, str):
            warning = raw_warning.strip()
            if warning and warning not in seen_warnings:
                seen_warnings.add(warning)
                sections.append(f"Notice: {warning}")

    return "\n\n".join(sections)


def cmd_run(args: argparse.Namespace) -> int:
    spec = _run_spec(args)
    emitter = EventEmitter(json_mode=args.json_events)
    if spec.dry_run:
        ledger = Ledger() if (spec.from_next or spec.mainline_verdict_ref or spec.prior_verdict_ref) and default_ledger_path().is_file() else None
        summary = FormationOrchestrator(spec, None, emitter=emitter, ledger=ledger).plan_preview()
        if args.json_events:
            emitter.emit("formation_resolved", task_id=spec.task_id, **summary)
            emitter.emit(
                "execution_finished",
                task_id=spec.task_id,
                ok=bool(summary.get("ok")),
                passed=bool(summary.get("ok")),
                mode=summary.get("mode"),
                status="dry_run" if summary.get("ok") else "blocked",
                dry_run=True,
                error=("; ".join(summary.get("blockers") or []) or None) if not summary.get("ok") else None,
            )
    else:
        ledger = Ledger()
        comms = EventComms(ledger, emitter)
        memory = SharedMemory(ledger, comms)
        resources = ResourceManager(ledger, auto_adapt=True)
        # Local and Turbo-auto stays on this machine: skip the SSH fleet probe.
        host = str(spec.fleet.target_host or "")
        skip_probe = host == "local" or (spec.is_turbo() and host in ("", "auto"))
        nodes = [] if skip_probe else probe_fleet(include_local=True)
        services = dict(ledger=ledger, comms=comms, memory=memory, resources=resources, fleet_nodes=nodes)
        executor = HerdrFleetWorkerExecutor(spec, view=spec.view, **services)
        orchestrator = FormationOrchestrator(
            spec, executor, emitter=emitter, no_viz=bool(getattr(args, "no_viz", False)), **services,
        )
        summary = orchestrator.execute()
        _maybe_post_run_review(
            ledger,
            run_id=str(summary.get("run_id") or ""),
            repo_path=str(spec.repo_path or ""),
            formation=str(summary.get("formation") or summary.get("mode") or spec.formation or ""),
            terminal_status=str(summary.get("status") or ""),
            origin="run",
        )
        _maybe_play_completion_sound(
            run_id=str(summary.get("run_id") or ""),
            formation=str(summary.get("formation") or summary.get("mode") or spec.formation or ""),
            terminal_status=str(summary.get("status") or ""),
            origin="run",
        )
    if args.json_events and args.json:
        emitter.emit("result", **summary)
    elif not args.json_events:
        # v2 run emitted a JSON summary by default.
        _output(args, summary)
        if not args.json:
            notices = _format_run_notices(summary)
            if notices:
                print(notices, file=sys.stderr)
    return EXIT_OK if summary.get("ok") else EXIT_FAILED


def _viz_repo(path: str | None) -> str:
    if path is not None:
        return str(Path(path).expanduser().resolve())
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=2,
        )
        if result.returncode == 0 and result.stdout.strip():
            return str(Path(result.stdout.strip()).resolve())
    except (OSError, subprocess.SubprocessError):
        pass
    return str(Path.cwd())


def _viz_scope(args: argparse.Namespace, repo: str) -> tuple[str | None, str | None]:
    if args.run is not None or args.batch is not None or args.repo is not None:
        return args.run, args.batch
    index = graph.list_viz_index(default_ledger_path(), repo_path=repo, limit=1)
    run_id = index["active_run_id"]
    return run_id, None if run_id else index["active_batch_id"]


def _viz_snapshot(
    db_path: Path, repo: str, run_id: str | None, batch_id: str | None, *,
    live: bool, include_lineage: bool = True, if_revision: str | None = None,
) -> dict:
    options = dict(live=live, if_revision=if_revision)
    if run_id is not None:
        return graph.build_run_graph(db_path, run_id, include_lineage=include_lineage, **options)
    if batch_id is not None:
        return graph.build_batch_graph(repo, batch_id, **options)
    return graph.build_repo_graph(db_path, repo, **options)


def cmd_graph(args: argparse.Namespace) -> int:
    db_path = default_ledger_path()
    if args.after_seq is not None:
        if args.run is None or args.index:
            raise ValueError("--after-seq 需要显式指定 --run，且不能与 --index 同用")
        page = graph.read_run_events_page(
            db_path, args.run, after_seq=args.after_seq, through_seq=args.through_seq,
            limit=100 if args.limit is None else args.limit,
        )
        print(json.dumps(page, ensure_ascii=False))
        return EXIT_OK
    if args.through_seq is not None or args.limit is not None:
        raise ValueError("--through-seq 和 --limit 需要 --after-seq")
    if args.index and (args.run is not None or args.batch is not None):
        raise ValueError("--index 需要仓库范围")
    repo = _viz_repo(args.repo)
    if args.index:
        print(json.dumps(graph.list_viz_index(db_path, repo_path=repo), ensure_ascii=False))
        return EXIT_OK
    if args.width < 1:
        raise ValueError("--width 必须为正整数")
    run_id, batch_id = _viz_scope(args, repo)
    snapshot = _viz_snapshot(
        db_path, repo, run_id, batch_id, live=args.live,
        include_lineage=not args.no_lineage, if_revision=args.if_revision,
    )
    if args.format == "json":
        output = json.dumps(snapshot, ensure_ascii=False)
    elif args.format == "html":
        output = viz_web.render_standalone_html(snapshot, live_sse=False, focus_enabled=False)
    else:
        output = viz_tui.render_graph_snapshot(snapshot, fmt=args.format, width=args.width)
    print(output)
    return EXIT_OK


def _watch_peek(binary: str, terminal: str) -> str:
    result = subprocess.run(
        [binary, "read", "--lines", "40", "--", terminal], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=3,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "无法读取 Herdr 终端")
    return result.stdout


def _watch_focus(binary: str, terminal: str) -> tuple[bool, str]:
    if not terminal or "/" in terminal or terminal.startswith("-"):
        return False, "当前节点没有可跳转的本机 Herdr 终端"
    try:
        pane = next((location["pane_id"] for address, _, location
                     in graph._terminal_locations(graph._herdr_listing(binary))
                     if address == terminal and location["pane_id"]), None)
    except (OSError, ValueError, subprocess.SubprocessError):
        pane = None
    actions = [("pane.focus", {"pane": pane})] if pane else []
    actions.extend((method, {"terminal": terminal}) for method in ("terminal.peek", "agent.focus"))
    for method, payload in actions:
        result = subprocess.run(
            [binary, "do", method, json.dumps(payload)], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=3,
        )
        if result.returncode == 0:
            return True, terminal
    return False, result.stderr.strip() or "无法跳转到 Herdr 终端"


def cmd_watch(args: argparse.Namespace) -> int:
    if not math.isfinite(args.interval) or args.interval <= 0:
        raise ValueError("--interval 必须为有限正数")
    repo, db_path = _viz_repo(args.repo), default_ledger_path()
    run_id, batch_id = _viz_scope(args, repo)
    hc = shutil.which(v1_driver.hc_bin())
    herdr = shutil.which(v1_driver.herdr_app_bin())
    return viz_tui.run_watch_tui(
        lambda _: _viz_snapshot(db_path, repo, run_id, batch_id, live=args.live),
        run_id=run_id, batch_id=batch_id, poll_interval=args.interval,
        peek_callback=(lambda terminal: _watch_peek(hc, terminal)) if hc else None,
        focus_callback=(lambda terminal: _watch_focus(herdr, terminal)) if herdr else None,
    )


def cmd_ui(args: argparse.Namespace) -> int:
    if not 0 <= args.port <= 65535 or args.idle_timeout < 0:
        raise ValueError("--port 必须在 0–65535 之间，--idle-timeout 必须为非负整数")
    repo = _viz_repo(args.repo)
    run_id, batch_id = _viz_scope(args, repo)
    repo_path = None if args.run is not None and args.repo is None else repo
    return viz_web.serve_viz_ui(
        db_path=default_ledger_path(), run_id=run_id, batch_id=batch_id, repo_path=repo_path,
        host="127.0.0.1", port=args.port, open_browser=not args.no_open, idle_timeout_secs=args.idle_timeout,
    )


def _ui_repo(args: argparse.Namespace, spec: ExecutionSpec | None = None) -> str:
    if getattr(args, "repo", None):
        return str(Path(args.repo).expanduser().resolve())
    if spec is not None and spec.repo_path:
        return str(Path(spec.repo_path).expanduser().resolve())
    return _viz_repo(None)


def _cmd_ui_verify_run(args: argparse.Namespace) -> int:
    if args.run:
        ledger: Ledger | None = Ledger()
        run = ledger.get_run(args.run)
        if run is None:
            raise ValueError(f"找不到 run {args.run!r}")
        spec = ExecutionSpec.from_dict(run["spec"])
        repo = _ui_repo(args, spec)
        spec = replace(spec, ui_verify=_ui_cli_policy(spec.ui_verify, args), repo_path=repo)
    else:
        repo = _ui_repo(args)
        policy = _ui_cli_policy(UiVerifyPolicy(), args)
        spec = ExecutionSpec(
            new_id("ui"), Path(repo).name or "ui", repo, "UI verify", "", ui_verify=policy,
        )
        if policy.mode == "always" or policy.required or policy.has_capture_target():
            ledger = Ledger()
            run = ledger.create_run(spec, base_sha=_git_head(repo))
        else:
            ledger = None
            run = None
    run_id = run["run_id"] if run else ""
    task_id = spec.task_id
    attempt_id = ""
    if ledger is not None and run is not None:
        attempts = ledger.list_attempts(run_id)
        if attempts:
            task_id = attempts[-1]["task_id"] or task_id
            attempt_id = attempts[-1]["attempt_id"]
    memory = SharedMemory(ledger, EventComms(ledger)) if ledger is not None and run_id else None
    resources = ResourceManager(ledger, auto_adapt=True) if ledger is not None else None
    restore_status = ""
    if ledger is not None and run is not None and run_id:
        current_status = str(run.get("status") or "")
        if current_status and current_status not in {"running", "paused"}:
            ledger.update_run_status(run_id, "running")
            restore_status = current_status
    try:
        result = ui_verify.run_ui_verification(
            spec,
            work_dir=repo,
            run_dir=ledger.run_dir(run_id) if ledger is not None and run_id else None,
            base_sha=str(run.get("base_sha") or "") if run else "",
            subject_sha=_git_head(repo),
            memory=memory,
            ledger=ledger,
            run_id=run_id,
            task_id=task_id,
            attempt_id=attempt_id,
            resources=resources,
            skip_review=bool(getattr(args, "skip_review", False)),
        )
    finally:
        if restore_status and ledger is not None:
            scratch = ledger.run_dir(run_id) / "ui-verify"
            if not prune._has_live_pid_lock(scratch):
                ledger.update_run_status(run_id, restore_status)
    payload = result.to_dict()
    payload["run_id"] = run_id
    _output(args, payload, _ui_result_text(result, run_id))
    return _ui_verify_exit(result, required=bool(getattr(args, "required", False)))


def _cmd_ui_verify_show(args: argparse.Namespace) -> int:
    if args.idle_timeout < 0:
        raise ValueError("--idle-timeout 必须为非负整数")
    ledger, run, _ = _run_context(args)
    spec = ExecutionSpec.from_dict(run["spec"])
    repo = args.repo or spec.repo_path or run.get("repo_path") or "."
    work = (run.get("summary") or {}).get("work_dir") or repo
    gate = ui_verify.closeout_gate(
        ledger, run["run_id"], head_sha=_git_head(str(work)), policy=spec.ui_verify, work_dir=str(work),
    )
    block = ui_verify.format_ui_verify_block(gate, run_id=run["run_id"], color=_stdout_color())
    human = block or f"UI VERIFY  · {str(gate.state or 'off').upper()}  {gate.reason}".rstrip()
    if not args.open:
        _output(args, gate.to_dict(), human)
        return EXIT_OK
    if args.json:
        _output(args, gate.to_dict())
    else:
        print(human)
    repo_path = None if args.run is not None and not args.repo else _viz_repo(args.repo)
    return _open_ui_verify(
        run["run_id"], repo_path=repo_path, idle_timeout=args.idle_timeout, focus=_ui_focus(gate.verdict_id),
    )


def _cmd_ui_verify_waive(args: argparse.Namespace) -> int:
    reason = str(args.reason or "").strip()
    if not reason:
        raise ValueError("--reason 不能为空")
    ledger, run, _ = _run_context(args)
    verdict = ui_verify.waive_ui_verify(
        SharedMemory(ledger, EventComms(ledger)), ledger,
        run_id=run["run_id"], reason=reason, subject_sha=str(args.sha or ""),
    )
    _output(args, verdict.to_dict(), f"waived {verdict.verdict_id} {verdict.summary}")
    return EXIT_OK


def cmd_ui_verify(args: argparse.Namespace) -> int:
    action = getattr(args, "ui_verify_action", None) or "run"
    if action == "show":
        return _cmd_ui_verify_show(args)
    if action == "waive":
        return _cmd_ui_verify_waive(args)
    return _cmd_ui_verify_run(args)


def _run_context(args: argparse.Namespace, *, read_only: bool = False) -> tuple[Ledger, dict, WorkerIdentity]:
    identity = args.identity
    ledger = Ledger(read_only=True) if read_only else Ledger()
    run_id = identity.run_id if identity.is_worker else args.run or identity.run_id
    if not run_id and not args.required_run:
        runs = ledger.list_runs(repo_path=str(Path.cwd()), limit=1)
        if runs:
            run_id = runs[0]["run_id"]
    if not run_id:
        raise ValueError("请用 --run 指定 run ID")
    run = ledger.get_run(run_id)
    if run is None:
        raise ValueError(f"找不到 run {run_id!r}")
    if identity.is_worker:
        attempt = ledger.get_attempt(identity.attempt_id)
        if attempt is not None and (attempt["run_id"], attempt["task_id"]) != (run_id, identity.task_id):
            raise WorkerForbidden("Worker 的 attempt 不属于当前 run 和任务")
    return ledger, run, identity


def _worker_research_scope(args: argparse.Namespace) -> tuple[Path, ResearchPolicy]:
    if args.research_dir is not None:
        raise WorkerForbidden("HFLOW_WORKER=1 禁止覆盖 --research-dir")
    try:
        ledger, run, identity = _run_context(args, read_only=True)
        attempt = ledger.get_attempt(identity.attempt_id)
    except (ValueError, LedgerError, sqlite3.Error) as exc:
        raise WorkerForbidden("无法验证 Worker 绑定的 run") from exc
    attempt = ledger.get_attempt(identity.attempt_id)
    if attempt is None:
        raise WorkerForbidden("找不到 Worker 绑定的 attempt")

    roots = [Path(raw).expanduser() for raw in (attempt.get("work_dir"), run.get("repo_path")) if raw]
    if not roots or any(not root.is_absolute() for root in roots):
        raise WorkerForbidden("Worker 缺少有效的绑定工作目录")
    try:
        if roots[0].is_symlink():
            raise WorkerForbidden("Worker 的绑定工作目录不能是符号链接")
        roots = [root.resolve() for root in roots]
        if args.repo is not None:
            requested = Path(args.repo).expanduser().resolve()
            if not any(requested.is_relative_to(root) for root in roots):
                raise WorkerForbidden("Worker 的 --repo 必须位于绑定的工作目录或仓库内")
        bound_root = roots[0]
        if not bound_root.is_dir() or research._resolve_workspace_root(bound_root) != bound_root:
            raise WorkerForbidden("Worker 的绑定工作目录必须是有效的项目根目录")
    except (OSError, RuntimeError, ValueError) as exc:
        raise WorkerForbidden("无法解析 Worker 绑定的研究目录") from exc
    return bound_root, ExecutionSpec.from_dict(run["spec"]).research


def _format_research_result(action: str, result: dict[str, Any]) -> str:
    if action == "list":
        lines = [f"{result['research_dir']} · {len(result['topics'])}/{result['total']} 个主题"]
        lines.extend(f"{topic['topic_id']}  [{topic['status']}]  {topic['title']}" for topic in result["topics"])
    elif action == "show":
        if "doc_content" in result:
            return result["doc_content"]
        topic = result["topic"]
        lines = [f"{topic['title']}  [{topic['status']}]  {topic['relative_path']}"]
        if result["summary_markdown"]:
            lines.append(result["summary_markdown"].rstrip())
        lines.extend(f"  {name}" for name in topic["documents"])
        for name, content in result.get("documents_content", {}).items():
            lines.extend((f"\n--- {name} ---", content.rstrip()))
    elif action == "index":
        state = "已更新" if result["updated"] else "待更新" if result["stale"] else "已同步"
        lines = [f"{result['index_path']} · {state} · {result['topic_count']} 个主题"]
    else:
        preview = "预览 · " if result["dry_run"] else ""
        lines = [f"{preview}{result['topic_path']}"]
        if action == "promote":
            lines.extend(f"  {item['status']}  {item['dest']}" for item in result["items"])
    lines.extend(f"警告：{warning}" for warning in result.get("warnings", ()))
    return "\n".join(lines)


def cmd_research(args: argparse.Namespace) -> int:
    action = args.action
    repo: str | Path = args.repo or "."
    options: dict[str, Any] = {"cli_research_dir": args.research_dir}
    if args.identity.is_worker:
        repo, options["spec_policy"] = _worker_research_scope(args)

    try:
        if action == "init":
            result = research.init_topic(
                repo, args.slug, title=args.title, date=args.date, tags=_csv(args.tags), status=args.status,
                summary=args.summary, run_id=args.research_run, docs=args.doc, reuse=args.reuse,
                dry_run=args.dry_run, ledger=Ledger(read_only=True) if args.research_run else None, **options,
            )
        elif action == "list":
            result = research.list_topics(
                repo, status=args.status, tag=args.tag, run_id=args.research_run,
                since=args.since, limit=args.limit, **options,
            )
        elif action == "show":
            result = research.show_topic(repo, args.topic, full=args.full, doc=args.doc, **options)
        elif action == "index":
            result = research.sync_index(repo, check_only=args.check, dry_run=args.dry_run, **options)
        else:  # promote
            ledger = Ledger(read_only=True) if args.from_run.strip() else None
            if ledger is not None and not ledger.db_path.is_file():
                raise research.ResearchNotFoundError("找不到 --from-run 对应的 run 数据库")
            result = research.promote_research(
                repo, topic_ref=args.topic, create_topic=args.create, title=args.title, date=args.date,
                from_run=args.from_run, artifact_id=args.artifact, task_id=args.task, kind=args.kind,
                include_notes=args.include_notes, from_worktree=args.from_worktree, worktree_paths=args.path,
                include_ignored=args.include_ignored, from_paths=args.from_paths, target_name=args.target_name,
                assets_subdir=args.assets_subdir, on_conflict=args.on_conflict, privacy_check=args.privacy_check,
                dry_run=args.dry_run, ledger=ledger, **options,
            )
    except research.ResearchNotFoundError as exc:
        print(f"错误：{exc}", file=sys.stderr)
        return EXIT_FAILED
    except (research.ResearchConflictError, research.ResearchPrivacyError) as exc:
        print(f"错误：{exc}", file=sys.stderr)
        return EXIT_CONFLICT

    _output(args, result, None if args.json else _format_research_result(action, result))
    return EXIT_OK if result["ok"] else EXIT_FAILED


def cmd_wait(args: argparse.Namespace) -> int:
    if args.for_event is None and not args.run and not args.identity.is_worker:
        args.timeout = int(args.timeout) if args.timeout is not None else 600
        return v1_driver.cmd_wait(args)
    if args.batch is not None:
        raise ValueError("事件等待不能与 --batch 一起使用")
    if args.after < 0 or args.quorum < 1 or (args.timeout is not None and not math.isfinite(args.timeout)):
        raise ValueError("请使用有效的游标、quorum 和超时")
    ledger, run, _ = _run_context(args)
    result = EventComms(ledger).wait_for(
        run["run_id"], for_event=args.for_event or "any", after_seq=args.after,
        task_id=args.task, to=args.to.lstrip("@") if args.to else None, subject_sha=args.subject_sha,
        quorum=args.quorum, wait_any=args.wait_any, timeout_secs=60 if args.timeout is None else args.timeout,
        require_heterogeneous=args.heterogeneous, only_decision=args.decision,
    )
    if args.json:
        _output(args, result.to_dict())
    else:
        print(f"{result.status} (cursor={result.cursor})")
        for event in result.events:
            print(f"[{event.seq}] {event.type} {event.actor} {event.payload.get('text', '')}".rstrip())
        if result.diagnostics:
            print(result.diagnostics)
    return {"matched": EXIT_OK, "timeout": EXIT_TIMEOUT}.get(result.status, EXIT_FAILED)


def _stdout_color() -> bool:
    if os.environ.get("NO_COLOR"):
        return False
    isatty = getattr(sys.stdout, "isatty", None)
    return bool(callable(isatty) and isatty())


def _git_lines(repo: str, *git_args: str) -> list[str] | None:
    if not repo:
        return None
    try:
        result = subprocess.run(
            ["git", "-C", repo, *git_args], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=2,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]


def _git_head(repo: str) -> str:
    lines = _git_lines(repo, "rev-parse", "--verify", "HEAD")
    return lines[0] if lines else ""


def _load_ui_scenario(path: str) -> dict[str, Any]:
    data = json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    if isinstance(data, list):
        return {"actions": data}
    if isinstance(data, dict):
        nested = data.get("scenario")
        return dict(nested) if isinstance(nested, dict) else dict(data)
    raise ValueError("--scenario-file 必须是 JSON 对象或动作列表")


def _ui_cli_policy(base: UiVerifyPolicy, args: argparse.Namespace) -> UiVerifyPolicy:
    updates: dict[str, Any] = {}
    if getattr(args, "command", None):
        updates["record_command"] = args.command
    if getattr(args, "url", None):
        updates["base_url"] = args.url
    if getattr(args, "dev_server", None):
        updates["dev_server_command"] = args.dev_server
    if getattr(args, "video", None):
        updates["video_path"] = args.video
    if getattr(args, "telemetry", None):
        updates["telemetry_path"] = args.telemetry
    if getattr(args, "context", None):
        updates["context"] = args.context
    if getattr(args, "reviewer", None) is not None:
        updates["reviewer"] = args.reviewer
    if getattr(args, "review_mode", None):
        updates["review_mode"] = args.review_mode
    if getattr(args, "max_duration", None) is not None:
        if not 5 <= args.max_duration <= 300:
            raise ValueError("--max-duration 必须在 5–300 秒之间")
        updates["max_duration_secs"] = args.max_duration
    if getattr(args, "allow_remote", False):
        updates["allow_remote"] = True
    if getattr(args, "required", False):
        updates["required"] = True
    if getattr(args, "scenario_file", None):
        updates["scenario"] = _load_ui_scenario(args.scenario_file)
    driver = getattr(args, "driver", None)
    if getattr(args, "skydive_prompt", None) is not None:
        updates["skydive_prompt"] = args.skydive_prompt
    if getattr(args, "skydive_prompt_file", None):
        updates["skydive_prompt_file"] = args.skydive_prompt_file
    if "skydive_prompt" in updates or "skydive_prompt_file" in updates:
        driver = driver or "skydive"
    if getattr(args, "koto_prompt", None) is not None:
        updates["koto_prompt"] = args.koto_prompt
    if getattr(args, "koto_prompt_file", None):
        updates["koto_prompt_file"] = args.koto_prompt_file
    if "koto_prompt" in updates or "koto_prompt_file" in updates:
        driver = driver or "koto"
    koto_flag_names = (
        "koto_prompt", "koto_prompt_file", "koto_url", "koto_target_app",
        "koto_max_turns", "koto_timeout", "koto_confirm_policy",
    )
    koto_flags_used = any(getattr(args, name, None) not in (None, "") for name in koto_flag_names)
    skydive_flags_used = (
        getattr(args, "skydive_prompt", None) is not None
        or bool(getattr(args, "skydive_prompt_file", None))
        or getattr(args, "skydive_timeout", None) is not None
    )
    if driver == "skydive" and koto_flags_used:
        raise ValueError("--driver skydive 不能与 --koto-* 选项同时使用")
    if driver == "koto" and skydive_flags_used:
        raise ValueError("--driver koto 不能与 --skydive-* 选项同时使用")
    if skydive_flags_used and koto_flags_used:
        raise ValueError("不能同时使用 --skydive-* 与 --koto-* 选项")
    if driver:
        updates["driver"] = driver
    if getattr(args, "skydive_timeout", None) is not None:
        if not 30 <= args.skydive_timeout <= 1800:
            raise ValueError("--skydive-timeout 必须在 30–1800 秒之间")
        updates["skydive_timeout_secs"] = args.skydive_timeout
    if getattr(args, "koto_url", None):
        updates["koto_url"] = koto_driver.validate_koto_url(args.koto_url)
    if getattr(args, "koto_target_app", None) is not None:
        updates["koto_target_app"] = args.koto_target_app
    if getattr(args, "koto_max_turns", None) is not None:
        if not 1 <= args.koto_max_turns <= 200:
            raise ValueError("--koto-max-turns 必须在 1–200 之间")
        updates["koto_max_turns"] = args.koto_max_turns
    if getattr(args, "koto_timeout", None) is not None:
        if not 30 <= args.koto_timeout <= 1800:
            raise ValueError("--koto-timeout 必须在 30–1800 秒之间")
        updates["koto_timeout_secs"] = args.koto_timeout
    if getattr(args, "koto_confirm_policy", None):
        updates["koto_confirm_policy"] = args.koto_confirm_policy
    if getattr(args, "server_log", None):
        updates["server_log_paths"] = [str(item) for item in args.server_log if str(item).strip()]
    if getattr(args, "server_log_command", None):
        updates["server_log_command"] = args.server_log_command
    criteria = _ui_criteria(args)
    if criteria:
        updates["acceptance_criteria"] = criteria
    if getattr(args, "ui_dual_review", False):
        updates["dual_review"] = True
    ui_host = getattr(args, "ui_host", None)
    if ui_host is not None:
        updates["capture_host"] = _normalize_compute_endpoint(ui_host, "--ui-host")
    if updates.get("driver") in ("skydive", "koto") or any(key in updates for key in ("record_command", "base_url", "dev_server_command", "video_path", "scenario")) or updates.get("required"):
        updates["mode"] = "always"
        updates["enabled"] = True
    if not updates:
        return base
    policy = replace(base, **updates)
    explicit = set(base.explicit_fields())
    if "capture_host" in updates:
        explicit.add("capture_host")
    return policy.carry_explicit_fields(explicit)


def _ui_verify_exit(result: Any, *, required: bool) -> int:
    if getattr(result, "blocked", False):
        return EXIT_FAILED
    if required and getattr(result, "status", "") in ("not_run", "skipped_unavailable"):
        return EXIT_FAILED
    return EXIT_OK


def _ui_result_text(result: Any, run_id: str) -> str:
    status = str(getattr(result, "status", "") or "")
    reason = str(getattr(result, "reason", "") or getattr(result, "summary", "") or "")
    if status == "not_run":
        return f"UI VERIFY  · NOT_RUN  {reason}".rstrip()
    state = "blocked" if getattr(result, "blocked", False) else {
        "pass": "pass",
        "fail": "inconclusive",
        "skipped_unavailable": "inconclusive",
        "capture_error": "inconclusive",
        "inconclusive": "inconclusive",
    }.get(status, "inconclusive")
    capture = result.capture if isinstance(getattr(result, "capture", None), dict) else {}
    video = str(capture.get("video_path") or "")
    telemetry = capture.get("telemetry") if isinstance(capture.get("telemetry"), dict) else {}
    data = {
        "state": state,
        "run_id": run_id,
        "p0_count": int(getattr(result, "p0_count", 0) or 0),
        "p1_count": int(getattr(result, "p1_count", 0) or 0),
        "subject_sha": str(getattr(result, "subject_sha", "") or ""),
        "decision": str(getattr(result, "decision", "") or ""),
        "video_path": video,
        "duration_ms": int(capture.get("duration_ms") or 0),
        "telemetry": telemetry,
        "findings": [*(getattr(result, "blocking_p0", None) or []), *(getattr(result, "advisory_p1", None) or [])],
    }
    block = ui_verify.format_ui_verify_block(data, run_id=run_id, color=_stdout_color())
    return block or f"UI VERIFY  · {status}  {reason}".rstrip()


def _ui_focus(verdict_id: str) -> str:
    if not verdict_id:
        return ""
    return "verdict/" + graph.encode_id_segment(verdict_id)


def _open_ui_verify(run_id: str, *, repo_path: str | None, idle_timeout: int, focus: str) -> int:
    kwargs: dict[str, Any] = {
        "db_path": default_ledger_path(),
        "run_id": run_id,
        "repo_path": repo_path,
        "host": "127.0.0.1",
        "open_browser": True,
        "idle_timeout_secs": idle_timeout,
        "media_enabled": True,
    }
    if focus:
        kwargs["focus"] = focus
    params = inspect.signature(viz_web.serve_viz_ui).parameters
    var_kw = any(item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values())
    accepted = kwargs if var_kw else {key: value for key, value in kwargs.items() if key in params}
    return viz_web.serve_viz_ui(**accepted)


def _closeout_ui_gate(args: argparse.Namespace, spec: ExecutionSpec, ledger: Ledger | None, run: dict | None):
    repo = args.repo or spec.repo_path or "."
    summary = (run or {}).get("summary") or {}
    work = args.work_dir or summary.get("work_dir") or repo
    base = str((run or {}).get("base_sha") or "")
    changed = _git_lines(str(work), "diff", "--name-only", base, "HEAD") if base else (list(spec.paths) or None)
    return ui_verify.closeout_gate(
        ledger,
        str((run or {}).get("run_id") or args.run or ""),
        head_sha=_git_head(str(work)),
        changed_paths=changed,
        work_dir=str(work),
        policy=spec.ui_verify,
        spec_criteria=list(spec.criteria or []),
    )


def _status_ui_verify(ledger: Ledger, run: dict) -> tuple[str, dict[str, Any] | None]:
    run_id = run["run_id"]
    try:
        verdicts = ledger.list_verdicts(run_id, kind="ui_visual")
    except TypeError:
        verdicts = ledger.list_verdicts(run_id)
    verdicts = [item for item in verdicts if getattr(item, "kind", "") == "ui_visual"]
    if not verdicts:
        return "", None
    spec = ExecutionSpec.from_dict(run["spec"])
    repo = spec.repo_path or run.get("repo_path") or "."
    work = (run.get("summary") or {}).get("work_dir") or repo
    gate = ui_verify.closeout_gate(
        ledger,
        run_id,
        head_sha=_git_head(str(work)),
        policy=spec.ui_verify,
        work_dir=str(work),
        spec_criteria=list(spec.criteria or []),
    )
    return f"  ui-verify {gate.state} P0×{gate.p0_count} P1×{gate.p1_count}", gate.to_dict()


def cmd_status(args: argparse.Namespace) -> int:
    if not (args.run or args.runs or args.identity.is_worker):
        return v1_driver.cmd_status(args)
    if args.runs and not args.identity.is_worker:
        if args.run:
            raise ValueError("--run 与 --runs 不能同时使用")
        records = Ledger().list_runs()
        _output(args, {"runs": records}, "\n".join(f"{r['run_id']} {r['status']} {r['repo_path']}" for r in records))
        return EXIT_OK
    ledger, run, _ = _run_context(args)
    run_id = run["run_id"]
    board = ledger.get_board(run_id)
    attempts = ledger.list_attempts(run_id)
    cursor = ledger.latest_seq(run_id)
    result = {"run": run, "board": board.to_dict() if board else None, "attempts": attempts, "cursor": cursor}
    lines = [f"{run_id} {run['status']} (cursor={cursor})"]
    if board:
        lines.extend(f"  {task.id} {task.status} {task.title}" for task in board.tasks)
    lines.extend(f"  {attempt['attempt_id']} {attempt['task_id']} {attempt['status']}" for attempt in attempts)
    ui_line, ui_payload = _status_ui_verify(ledger, run)
    if ui_payload is not None:
        result["ui_verify"] = ui_payload
        lines.append(ui_line)
    _output(args, result, "\n".join(lines))
    return EXIT_OK


def _submit_verdict(args: argparse.Namespace, run: dict, identity: WorkerIdentity, ledger: Ledger) -> AuditVerdict:
    data = _object(_json_file(args.file)).copy()
    live_stack = model_stack.ModelStack()

    def _launched_attempt_family(attempt_id: str, attempt: dict[str, Any] | None = None) -> str:
        if not attempt_id:
            return ""
        row = attempt
        if row is None:
            try:
                row = ledger.get_attempt(attempt_id)
            except Exception:
                row = None
        recorded = str((row or {}).get("model_family") or "").strip().lower()
        if recorded:
            return "unknown" if recorded == "any" else recorded
        try:
            spawn_fn = getattr(ledger, "latest_attempt_spawn_meta", None)
            if callable(spawn_fn):
                meta = spawn_fn(run["run_id"], attempt_id)
                fam = str((meta or {}).get("model_family") or "").strip().lower()
                if fam:
                    return "unknown" if fam == "any" else fam
        except Exception:
            pass
        return ""

    if identity.is_worker:
        if data.get("kind") == "ui_visual":
            raise WorkerForbidden("Worker 不可提交 ui_visual 视觉验收判决")
        # The ledger's verdict upsert accepts existing IDs within a run. Allocate a new ID for each worker submission.
        data.pop("verdict_id", None)
        data["task_id"] = identity.task_id
        data["attempt_id"] = identity.attempt_id
        attempt = ledger.get_attempt(identity.attempt_id)
        runner = attempt["runner"] if attempt else identity.actor
        attempt_host = str((attempt or {}).get("host") or "local").strip() or "local"
        fam = _launched_attempt_family(identity.attempt_id, attempt=attempt) or runner_family(
            runner, stack=live_stack, ledger=ledger, host_id=attempt_host,
        )
        data.update(auditor_runner=runner, model_family=fam)
    data["run_id"] = run["run_id"]
    data.setdefault("task_id", identity.task_id or ExecutionSpec.from_dict(run["spec"]).task_id)
    data.setdefault("attempt_id", identity.attempt_id)
    data.setdefault("auditor_runner", identity.actor or "coordinator")
    if not identity.is_worker:
        recorded_fam = _launched_attempt_family(str(data.get("attempt_id") or ""))
        if recorded_fam:
            data["model_family"] = recorded_fam
        else:
            data.setdefault(
                "model_family",
                runner_family(data["auditor_runner"], stack=live_stack, ledger=ledger),
            )
    data.setdefault("summary", "")
    data["passed"] = parse_strict_bool(data.get("passed"), field_name="passed")
    data["verify_passed"] = parse_strict_bool(data.get("verify_passed", False), field_name="verify_passed")
    decision = data.get("decision", "pass" if data["passed"] else "fail")
    if type(decision) is bool:
        decision = "pass" if decision else "fail"
    if decision not in VERDICT_DECISIONS or data["passed"] != (decision == "pass"):
        raise ValueError("verdict 的 passed 与 decision 不一致")
    data["decision"] = decision
    if data.get("kind", "independent_audit") not in VERDICT_KINDS:
        raise ValueError("无效的 verdict kind")
    return AuditVerdict(**{f.name: data[f.name] for f in fields(AuditVerdict) if f.name in data})


def cmd_data(args: argparse.Namespace) -> int:
    ledger, run, identity = _run_context(args)
    run_id = run["run_id"]
    spec = ExecutionSpec.from_dict(run["spec"])
    task_id, attempt_id = identity.task_id or spec.task_id, identity.attempt_id
    actor = identity.actor or "coordinator"
    comms = EventComms(ledger)
    memory = SharedMemory(ledger, comms)
    action = getattr(args, "action", None)
    match args.cmd, action:
        case "mention", _:
            result = comms.send_mention(
                run_id, actor=actor, to=args.target.lstrip("@"), text=args.text, task_id=task_id,
                attempt_id=attempt_id, in_reply_to=args.in_reply_to, subject_sha=args.subject_sha,
                wakeup=not args.no_wakeup,
            ).to_dict()
        case "note", "add":
            content = _read_text(args.file) if args.file else args.text
            if not content.strip():
                raise ValueError("note 内容不能为空")
            result = ledger.save_note(run_id, task_id, attempt_id, actor, content)
            ledger.append_event(
                run_id, "note.added", actor, task_id=task_id, attempt_id=attempt_id,
                payload_ref=result["path"], payload={"note_id": result["note_id"]},
            )
        case "note", "next":
            if args.file and args.next_instructions is not None:
                raise ValueError("--file 与 --next 不能同时使用")
            if not args.file and not args.next_instructions:
                raise ValueError("--snapshot-sha 需要配合 --next 使用")
            data = _object(_json_file(args.file)) if args.file else {
                "snapshot_sha": args.snapshot_sha, "next_instructions": args.next_instructions,
            }
            attempt = ledger.get_attempt(attempt_id) if attempt_id else None
            if identity.is_worker:
                data.pop("id", None)
                data.pop("checkpoint_id", None)
                data.update(task_id=task_id, attempt_id=attempt_id)
                if attempt:
                    data.update(branch=attempt["branch"], runner=attempt["runner"])
            data["run_id"] = run_id
            data.setdefault("task_id", task_id)
            data.setdefault("attempt_id", attempt_id)
            data.setdefault("base_sha", run["base_sha"])
            if args.done:
                data["done"] = True
            path, checkpoint = memory.publish_next(NextCheckpoint.from_dict(data), actor=actor)
            result = {**checkpoint.to_dict(), "path": str(path)}
        case "artifact", "add":
            file = Path(args.file).expanduser()
            if not attempt_id:
                candidates = ledger.list_attempts(run_id)
                match_attempt = next(
                    (attempt for attempt in reversed(candidates) if attempt["work_dir"] and
                     file.absolute().is_relative_to(Path(attempt["work_dir"]).resolve())), None,
                )
                if match_attempt:
                    task_id, attempt_id = match_attempt["task_id"], match_attempt["attempt_id"]
            manifest = memory.publish_artifact(
                run_id, task_id, attempt_id, base_sha=run["base_sha"], subject_sha=args.subject_sha,
                files=[(args.kind, file)], actor=actor,
            )
            result = manifest.to_dict()
        case "artifact", "list":
            result = [manifest.to_dict() for manifest in ledger.list_manifests(run_id)]
        case "verdict", "submit":
            path, verdict = memory.submit_verdict(_submit_verdict(args, run, identity, ledger), actor=actor)
            result = {**verdict.to_dict(), "path": str(path)}
        case "verdict", "show":
            if args.id:
                verdict = ledger.get_verdict(args.id)
                if verdict is None or verdict.run_id != run_id:
                    raise ValueError(f"在当前 run 中找不到 verdict {args.id!r}")
                result = verdict.to_dict()
            else:
                result = [verdict.to_dict() for verdict in ledger.list_verdicts(run_id)]
        case "verdict", "compare":
            result = memory.compare_run_verdict(run_id, args.audit, args.against).to_dict()
        case "board", "show":
            board = ledger.get_board(run_id)
            result = board.to_dict() if board else None
        case "board", "apply":
            data = _json_file(args.file)
            if isinstance(data, dict):
                if data.get("run_id") not in (None, run_id):
                    raise ValueError("任务板文件的 run_id 与 --run 不一致")
                data = data.get("tasks")
            if not isinstance(data, list):
                raise ValueError("任务板必须包含 tasks 列表")
            tasks = [BoardTask.from_dict(_object(task)) for task in data]
            validate_board_dag(tasks, check_parallel_path_overlap=spec.isolation != "worktree")
            board = ledger.save_board(TaskBoard(run_id=run_id, tasks=tasks), expected_revision=args.expected_revision)
            result = board.to_dict()
            ledger.append_event(run_id, "board.updated", actor, payload=result)
        case _:
            raise ValueError("未知数据面命令")
    _output(args, result)
    return EXIT_OK


def _build_run_cleanup_fn(
    attempts: list[dict[str, Any]],
    *,
    repo_path: str,
    main_work_dir: str | None,
    ledger: Ledger,
    run: dict[str, Any],
    research_policy: ResearchPolicy,
    notes: list[str] | None = None,
):
    repo = Path(repo_path).expanduser().resolve()
    main_work = Path(main_work_dir).expanduser().resolve() if main_work_dir else repo
    terminal_ids: list[str] = []
    extra_worktrees: dict[Path, dict[str, Any]] = {}
    main_attempt: dict[str, Any] | None = None
    for attempt in attempts:
        tid = str(attempt.get("terminal_id") or "").strip()
        if tid and tid not in terminal_ids:
            terminal_ids.append(tid)
        raw_dir = attempt.get("work_dir")
        if isinstance(raw_dir, str) and raw_dir.strip() and "\0" not in raw_dir:
            candidate = Path(raw_dir).expanduser()
            if candidate.is_symlink():
                continue
            candidate = candidate.resolve()
            if candidate == main_work and candidate != repo:
                main_attempt = attempt
            elif candidate != repo and candidate != main_work:
                extra_worktrees.setdefault(candidate, attempt)

    has_primary_wt = main_work != repo and main_work.is_dir()
    if not terminal_ids and not extra_worktrees and not has_primary_wt:
        return None

    def salvage(worktree: Path, attempt: dict[str, Any], *, base_sha_override: str | None = None) -> str:
        if not worktree.is_dir():
            return ""
        research_dir = research.resolve_research_root(
            worktree, spec_policy=research_policy, strict_config=True,
        ).relative_dir
        base_sha = str(run.get("base_sha") or "") if base_sha_override is None else base_sha_override
        discovered = research.discover_worktree_research(worktree, research_dir=research_dir, base_sha=base_sha)
        pending = set()
        for rel in discovered["all_files"]:
            if research.is_skippable_generated_root_index(
                worktree, rel, discovered["research_dir"], base_sha=base_sha,
            ):
                continue
            try:
                (worktree / rel).lstat()
            except FileNotFoundError:
                continue  # A tracked deletion has no file to archive.
            pending.add(rel)
        if not pending:
            return ""

        outcome = research.salvage_worktree_research(
            worktree, ledger=ledger, run_id=run["run_id"], task_id=str(attempt.get("task_id") or ""),
            attempt_id=str(attempt.get("attempt_id") or ""), research_dir=research_dir, base_sha=base_sha,
        )
        # The research publisher reports success as `salvaged` when `ok` is absent.
        if not outcome.get("ok", outcome.get("salvaged")) or not outcome.get("complete", True):
            detail = "; ".join(outcome.get("errors") or []) or outcome.get("error")
            suffix = f"：{detail}" if detail else ""
            raise research.ResearchError(f"研究文件归档未完成，已保留工作树{suffix}")
        remaining = pending.difference(outcome.get("files") or [])
        if remaining:
            raise research.ResearchError(f"{len(remaining)} 个研究文件未能归档，已保留工作树")
        return f"已归档 {outcome['count']} 个研究文件。恢复命令 {outcome['promote_hint']}"

    def cleanup() -> dict[str, Any]:
        errors: list[str] = []
        research_notes: list[str] = []
        preserved_worktrees: list[str] = []
        salvaged_worktrees: list[str] = []
        for tid in terminal_ids:
            try:
                v1_driver.close_terminal_by_id(tid)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                errors.append(f"terminal {tid}: {exc}")
        if main_work != repo and main_work.is_dir():
            # Salvage any uncommitted/ignored research files remaining in the primary worktree
            # before closeout removes it; committed files are already merged into target.
            head_proc = subprocess.run(
                ["git", "-C", str(main_work), "rev-parse", "--verify", "HEAD"],
                stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False, timeout=15,
            )
            primary_base = head_proc.stdout.strip() if head_proc.returncode == 0 else ""
            fallback_att = main_attempt or {
                "task_id": str((run.get("spec") or {}).get("task_id") or "closeout") if isinstance(run.get("spec"), dict) else "closeout",
                "attempt_id": "",
            }
            try:
                primary_msg = salvage(main_work, fallback_att, base_sha_override=primary_base)
                if primary_msg:
                    research_notes.append(primary_msg)
                salvaged_worktrees.append(str(main_work))
            except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
                message = f"主工作树 {main_work} 的研究文件归档失败：{exc}"
                errors.append(message)
                research_notes.append(message)
                preserved_worktrees.append(str(main_work))
        if extra_worktrees:
            listed = subprocess.run(
                ["git", "-C", str(repo), "worktree", "list", "--porcelain", "-z"],
                stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False,
            )
            registered = set(listed.stdout.split("\0")) if listed.returncode == 0 else set()
            removed_any = False

            def _remove_git(argv: list[str]):
                return subprocess.run(
                    [argv[0], "-C", str(repo), *argv[1:]],
                    stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False,
                    timeout=60,
                )

            for worktree, attempt in extra_worktrees.items():
                if f"worktree {worktree}" in registered:
                    try:
                        message = salvage(worktree, attempt)
                    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
                        message = f"工作树 {worktree} 的研究文件归档失败：{exc}"
                        errors.append(message)
                        research_notes.append(message)
                        preserved_worktrees.append(str(worktree))
                        continue
                    if message:
                        research_notes.append(message)
                    try:
                        res = worktree_gc.safe_remove_worktree(
                            repo, worktree, force=True, ledger=ledger, cleanup_empty_parent=True,
                            timeout=60.0, run_cmd=_remove_git,
                        )
                    except (OSError, subprocess.TimeoutExpired) as exc:
                        msg = f"工作树 {worktree} 的已沉淀研究校验失败，已保留：{exc}"
                        errors.append(msg)
                        research_notes.append(msg)
                        preserved_worktrees.append(str(worktree))
                        continue
                    if res.blocked and res.reason == "promoted_research_check_failed":
                        msg = f"工作树 {worktree} 的已沉淀研究校验失败，已保留：{res.error}"
                        errors.append(msg)
                        research_notes.append(msg)
                        preserved_worktrees.append(str(worktree))
                        continue
                    if res.blocked:
                        msg = f"工作树 {worktree} 含已沉淀研究目标，已保留"
                        research_notes.append(msg)
                        preserved_worktrees.append(str(worktree))
                        continue
                    if not res.removed:
                        if res.returncode == 124:
                            msg = f"工作树 {worktree} 的已沉淀研究校验失败，已保留：{(res.stderr or res.error)}"
                            errors.append(msg)
                            research_notes.append(msg)
                            preserved_worktrees.append(str(worktree))
                            continue
                        detail = (res.stderr or "").strip()
                        if not detail:
                            detail = (res.error or "").strip()
                            for prefix in (f"{worktree}: ", f"{Path(worktree).absolute()}: "):
                                if detail.startswith(prefix):
                                    detail = detail[len(prefix):]
                                    break
                        errors.append(f"worktree {worktree}: {detail}")
                    else:
                        removed_any = True
            if removed_any:
                subprocess.run(
                    ["git", "-C", str(repo), "worktree", "prune"],
                    stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False,
                )
        if notes is not None:
            notes.extend(research_notes)
        return {
            "ok": not errors,
            "errors": errors,
            "research_notes": research_notes,
            "preserved_worktrees": preserved_worktrees,
            "salvaged_worktrees": salvaged_worktrees,
        }

    return cleanup


def _run_ui_cleanup(ledger: Ledger, run_id: str):
    """Delete only this run's ui-verify scratch. Other runs and temp dirs stay."""

    def cleanup_ui() -> dict[str, Any]:
        return prune.cleanup_run_ui_scratch(ledger.run_dir(run_id), dry_run=False)

    return cleanup_ui


def cmd_prune(args: argparse.Namespace) -> int:
    for name, value in (
        ("--days", args.days),
        ("--max-mb", args.max_mb),
        ("--tmp-hours", args.tmp_hours),
        ("--rule-evidence-days", args.rule_evidence_days),
        ("--rule-evidence-max-mb", args.rule_evidence_max_mb),
        ("--retro-days", args.retro_days),
    ):
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"{name} 必须为非负有限数")
    policy = _prune_policy_from_args(args)
    report = prune.run_prune(policy, apply=bool(args.apply))
    _output(args, report.to_dict(), prune.format_prune_report(report))
    return EXIT_OK if report.ok else EXIT_FAILED


def cmd_agy_switch(args: argparse.Namespace) -> int:
    if args.reload_only and args.no_reload:
        raise ValueError("--reload-only 与 --no-reload 不能同时使用")
    for name, value in (("--quit-timeout", args.quit_timeout), ("--resume-timeout", args.resume_timeout)):
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"{name} 必须为大于 0 的有限数")
    if isinstance(args.concurrency, bool) or not isinstance(args.concurrency, int) or not 1 <= args.concurrency <= 32:
        raise ValueError("--concurrency 必须为 1 到 32 的整数")
    options = agy_switch.AgySwitchOptions(
        force=bool(args.force),
        reload_only=bool(args.reload_only),
        no_reload=bool(args.no_reload),
        dry_run=bool(args.dry_run),
        include_working=bool(args.include_working),
        continue_only=bool(args.continue_only),
        use_browser=bool(args.browser),
        target_terminals=tuple(_csv(args.terminals)),
        quit_timeout=args.quit_timeout,
        resume_timeout=args.resume_timeout,
        concurrency=args.concurrency,
        quiet=bool(args.json),
    )
    report = agy_switch.run_agy_switch(options)
    _output(args, report.to_dict(), report.summary or agy_switch.format_switch_report(report))
    return EXIT_OK if report.ok else EXIT_FAILED


def cmd_stop(args: argparse.Namespace) -> int:
    ledger = _ledger()
    operation = worktree_gc.execute_stop_run if args.apply else worktree_gc.plan_stop_run
    report = operation(
        ledger, args.run, discard_unmerged=args.discard_unmerged, keep_git=args.keep_git, reason=args.reason,
    )
    payload = report.to_dict()
    if args.json:
        print(json.dumps(payload, ensure_ascii=False))
    else:
        state = f"{report.previous_status or '?'} → {report.new_status or report.previous_status or '?'}"
        terminal_ids = report.closed_terminals if args.apply else report.planned_terminals
        terminal_action = "closed" if args.apply else "planned"
        lines = [f"STOP [{ 'apply' if args.apply else 'plan' }] {args.run}: {state}"]
        lines.append(f"  terminals {terminal_action}: {len(terminal_ids)}")
        lines.extend(f"    {tid}" for tid in terminal_ids)
        plans = report.git_gc.plans
        if plans:
            for plan in plans:
                disposition = "discard" if plan.action == "remove" and plan.unique_commits else "keep" if plan.action == "keep" else plan.action
                commits = ", ".join(plan.unique_commits) or "none"
                lines.append(f"  git {disposition}: {plan.worktree_path} (unique commits: {commits})")
                if plan.reason:
                    lines.append(f"    reason: {plan.reason}")
        elif args.keep_git:
            lines.append("  git: kept (--keep-git)")
        lines.extend(f"  refused: {error}" for error in report.errors)
        lines.extend(f"  note: {note}" for note in report.notes)
        print("\n".join(lines))
    return EXIT_OK if report.ok else EXIT_INVALID_INPUT


def cmd_closeout(args: argparse.Namespace) -> int:
    emitter = EventEmitter(json_mode=args.json_events, run_id=args.run or "")
    work_dir, branch, target = args.work_dir, args.branch, args.target
    options: dict[str, Any] = {}
    research_notes: list[str] = []
    ledger: Ledger | None = None
    run: dict | None = None
    if args.run:
        ledger, run, _ = _run_context(args)
        spec = ExecutionSpec.from_dict(run["spec"])
        summary = run["summary"]
        attempts = ledger.list_attempts(args.run)
        work_dir = work_dir or summary.get("work_dir")
        branch = branch or summary.get("work_branch") or summary.get("branch")
        target = target or spec.target_branch or (run["target_ref"] if run["target_ref"] != "HEAD" else None)
        if target:
            target = target.removeprefix("refs/heads/")
        expected_sha = summary.get("verified_sha") or summary.get("subject_sha")
        if branch and not work_dir:
            work_dir = next((attempt["work_dir"] for attempt in reversed(attempts)
                             if attempt["branch"] == branch and attempt["work_dir"]), None)
        cleanup_fn = _build_run_cleanup_fn(
            attempts, repo_path=args.repo or spec.repo_path, main_work_dir=work_dir,
            ledger=ledger, run=run, research_policy=spec.research, notes=research_notes,
        )
        options.update(
            apply=args.apply, run_id=args.run, comms=EventComms(ledger, emitter),
            allowed_paths=spec.paths or None, expected_verified_sha=expected_sha,
            ledger=ledger, base_sha=str(run.get("base_sha") or ""),
        )
        if cleanup_fn is not None:
            options["cleanup_terminals_fn"] = cleanup_fn
        options["cleanup_ui_fn"] = _run_ui_cleanup(ledger, args.run)
    else:
        spec = ExecutionSpec.from_dict({
            "version": "2.0", "repoPath": args.repo or ".",
            "taskId": args.task_id or new_id("closeout"), "title": args.title or "Automated closeout",
            "project": args.project or Path(args.repo or ".").resolve().name,
        })
    policy = spec.closeout_policy
    spec.closeout_policy = replace(
        policy, mode="open_pr" if args.protected else policy.mode,
        protected_repo=args.protected or policy.protected_repo,
        auto_push=args.auto_push or policy.auto_push, cleanup_all=policy.cleanup_all and not args.no_cleanup,
    )
    ui_gate = _closeout_ui_gate(args, spec, ledger, run)
    result = run_closeout(
        spec, repo_path=args.repo or spec.repo_path, work_dir=work_dir, work_branch=branch,
        target_branch=target, emitter=emitter, ui_gate=ui_gate, **options,
    )
    if research_notes:
        result.summary = "\n".join(filter(None, (result.summary, *research_notes)))
    if (
        args.apply
        and result.ok
        and ledger is not None
        and run is not None
        and str(run.get("status") or "") == "awaiting_closeout"
    ):
        ledger.update_run_status(str(args.run), "completed")
    if args.apply:
        closeout_status = str(getattr(result, "status", "") or "")
        _maybe_post_run_review(
            ledger,
            run_id=str(args.run or ""),
            repo_path=str(args.repo or spec.repo_path or ""),
            closeout_status=closeout_status,
            terminal_status="completed" if result.ok else closeout_status,
            origin="closeout",
        )
        _maybe_play_completion_sound(
            run_id=str(args.run or ""),
            terminal_status="completed" if result.ok else closeout_status,
            origin="closeout",
        )
    if not args.json_events:
        if not args.json and ui_gate.state != "off":
            block = ui_verify.format_ui_verify_block(ui_gate, run_id=args.run or "", color=_stdout_color())
            if block:
                print(block)
        _output(args, result.to_dict(), f"CLOSEOUT [{result.status}] {result.summary}")
    elif args.json:
        emitter.emit("result", **result.to_dict())
    return EXIT_OK if result.ok else EXIT_FAILED


def _format_delivery_result(result: Any) -> str:
    if result.status in ("needs_human", "aborted", "failed"):
        lines = [delivery.format_escalation_report(result)]
    else:
        lines = [f"DELIVERY [{result.status}] {result.summary}"]
        if result.pr_url:
            lines.append(result.pr_url)
        if result.rule_onboarding_hint:
            lines.append(result.rule_onboarding_hint)
    lines.extend(f"  note: {note}" for note in result.notes)
    return "\n".join(lines)


def _validate_judge_timeout(value: int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or not 30 <= value <= 1800:
        raise ValueError(f"--judge-timeout 必须是 30 到 1800 之间的整数（收到 {value}）")
    return value


def _format_delivery_table(items: list[dict[str, Any]]) -> list[str]:
    header = f"{'DELIVERY_ID':<20} {'RUN_ID':<18} {'STATUS':<12} {'TARGET':<15} {'UPDATED_AT':<20} SUMMARY"
    lines = [header]
    for item in items:
        dlv_id = str(item.get("delivery_id") or "-")
        run_id = str(item.get("run_id") or "-")
        status = str(item.get("status") or "-")
        target = str(item.get("target") or "-")
        updated = str(item.get("updated_at") or item.get("created_at") or "-")
        summary = str(item.get("summary") or "").replace("\n", " ").strip()
        if len(summary) > 80:
            summary = summary[:77] + "..."
        lines.append(f"{dlv_id:<20} {run_id:<18} {status:<12} {target:<15} {updated:<20} {summary}".rstrip())
    return lines


def _format_delivery_list(items: list[dict[str, Any]], reaped: list[dict[str, Any]]) -> str:
    lines: list[str] = []
    if reaped:
        ids = ", ".join(str(item.get("delivery_id") or "") for item in reaped)
        lines.append(f"Reaped {len(reaped)} stale judging delivery(s): {ids}")
    if not items:
        lines.append("(no deliveries)")
        return "\n".join(lines)
    lines.extend(_format_delivery_table(items))
    return "\n".join(lines)


def _format_dismiss_stale(items: list[dict[str, Any]], *, plan_only: bool) -> str:
    if not items:
        return "[DRY-RUN] No matching deliveries to dismiss." if plan_only else "No matching deliveries dismissed."
    prefix = (
        f"[DRY-RUN] Would dismiss {len(items)} delivery(s):"
        if plan_only else f"Dismissed {len(items)} delivery(s):"
    )
    return "\n".join([prefix, *_format_delivery_table(items)])


def _derive_run_primary_runner(run: dict[str, Any], attempts: list[dict[str, Any]]) -> str:
    """Derive a best-effort primary author runner from a run's summary and attempt ledger."""
    readonly_roles = {"auditor", "navigator", "judge"}
    resolved_mode = str(run.get("resolved_mode") or "").strip().lower()
    summary = run.get("summary")
    if resolved_mode == "race" and isinstance(summary, dict):
        winner = summary.get("winner")
        w_runner = ""
        w_att = ""
        w_task = ""
        w_branch = ""
        if isinstance(winner, dict):
            w_runner = str(winner.get("runner") or "").strip()
            w_att = str(winner.get("attempt_id") or "").strip()
            w_task = str(winner.get("task_id") or "").strip()
            w_branch = str(winner.get("branch") or "").strip()
        elif isinstance(winner, str) and winner.strip():
            w_att = winner.strip()
        if w_att or w_task or w_branch:
            for attempt in reversed(attempts):
                role = str(attempt.get("role") or "").strip().lower()
                if role in readonly_roles:
                    continue
                if role == "candidate":
                    a_id = str(attempt.get("attempt_id") or "").strip()
                    t_id = str(attempt.get("task_id") or "").strip()
                    br = str(attempt.get("branch") or "").strip()
                    matched = (
                        (w_att and a_id == w_att)
                        or (w_att and w_branch and br == w_branch)
                        or (not w_att and w_task and t_id == w_task)
                        or (not w_att and not w_task and w_branch and br == w_branch)
                    )
                    if not matched:
                        continue
                runner = str(attempt.get("runner") or "").strip()
                if runner:
                    return runner
        if w_runner:
            return w_runner
    for attempt in reversed(attempts):
        if str(attempt.get("role") or "").strip().lower() in readonly_roles:
            continue
        runner = str(attempt.get("runner") or "").strip()
        if runner:
            return runner
    return ""


def cmd_deliver(args: argparse.Namespace) -> int:
    emitter = EventEmitter(json_mode=args.json_events, run_id=args.run or "")
    judge_timeout = _validate_judge_timeout(getattr(args, "judge_timeout", None))
    has_list = bool(getattr(args, "list", False))
    has_dismiss = bool(getattr(args, "_dismiss_set", False)) or bool(getattr(args, "dismiss", ""))
    has_dismiss_stale = bool(getattr(args, "dismiss_stale", False))
    if sum((has_list, has_dismiss, has_dismiss_stale)) > 1:
        raise ValueError("--list、--dismiss 与 --dismiss-stale 不能同时使用")

    if has_list:
        ledger = Ledger()
        stale_secs = max(DEFAULT_DELIVERY_STALE_JUDGING_SECS, 3 * int(delivery_config()["judge_timeout_secs"]))
        reaped = ledger.reap_stale_deliveries(max_judging_age_secs=stale_secs)
        items = ledger.list_deliveries(
            run_id=str(args.run or "").strip(),
            status=str(getattr(args, "status", "") or "").strip(),
        )
        payload = {"deliveries": items, "reaped_judging": reaped}
        if not args.json_events:
            _output(args, payload, _format_delivery_list(items, reaped))
        else:
            emitter.emit("result", **payload)
        return EXIT_OK

    if has_dismiss:
        delivery_id = str(getattr(args, "dismiss", "") or "").strip()
        if not delivery_id:
            raise ValueError("请指定有效的 --dismiss DELIVERY_ID")
        ledger = Ledger()
        updated = ledger.dismiss_delivery(delivery_id, reason=str(getattr(args, "reason", "") or ""))
        if updated is None:
            raise ValueError(f"未找到 delivery 记录: {delivery_id}")
        human = (
            f"DELIVERY [{updated.get('status', 'cancelled')}] "
            f"{updated.get('delivery_id', delivery_id)} {updated.get('summary') or ''}"
        ).rstrip()
        if not args.json_events:
            _output(args, updated, human)
        else:
            emitter.emit("result", **updated)
        return EXIT_OK

    if has_dismiss_stale:
        hours = float(getattr(args, "older_than_hours", 0.0))
        if not math.isfinite(hours) or hours < 0:
            raise ValueError("--older-than-hours 必须是非负数")
        raw_status = str(getattr(args, "status", "") or "").strip()
        parsed_statuses = tuple(s.strip().lower() for s in raw_status.split(",") if s.strip()) if raw_status else ()
        statuses = parsed_statuses or ("needs_human", "judging", "pending", "needs_fix")
        ledger = Ledger()
        items = ledger.dismiss_stale_deliveries(
            statuses=statuses,
            older_than_secs=int(hours * 3600),
            reason=str(getattr(args, "reason", "") or ""),
            dry_run=bool(args.plan),
        )
        payload = {
            "plan_only": bool(args.plan),
            "count": len(items),
            "deliveries": items,
        }
        if not args.json_events:
            _output(args, payload, _format_dismiss_stale(items, plan_only=bool(args.plan)))
        else:
            emitter.emit("result", **payload)
        return EXIT_OK

    work_dir, branch, target_branch = args.work_dir, args.branch, args.target
    ledger: Ledger | None = None
    run: dict | None = None
    options: dict[str, Any] = {}
    resume_arg = str(args.resume or "").strip()
    resume_id = str(args.delivery_id or "").strip()
    if not resume_id and resume_arg and resume_arg != "__latest__":
        resume_id = resume_arg
    if args.run:
        ledger, run, _ = _run_context(args)
        spec = ExecutionSpec.from_dict(run["spec"])
        summary = run.get("summary") or {}
        attempts = ledger.list_attempts(args.run)
        work_dir = work_dir or summary.get("work_dir")
        branch = branch or summary.get("work_branch") or summary.get("branch")
        if not target_branch:
            target_branch = spec.target_branch or (run["target_ref"] if run.get("target_ref") != "HEAD" else None)
        if isinstance(target_branch, str):
            target_branch = target_branch.removeprefix("refs/heads/")
        if branch and not work_dir:
            work_dir = next((attempt["work_dir"] for attempt in reversed(attempts)
                             if attempt["branch"] == branch and attempt["work_dir"]), None)
        cleanup_fn = _build_run_cleanup_fn(
            attempts, repo_path=args.repo or spec.repo_path, main_work_dir=work_dir,
            ledger=ledger, run=run, research_policy=spec.research,
        )
        if cleanup_fn is not None:
            options["cleanup_terminals_fn"] = cleanup_fn
        options["cleanup_ui_fn"] = _run_ui_cleanup(ledger, args.run)
        subject_sha = str(summary.get("verified_sha") or summary.get("subject_sha") or "")
        options.update(
            ledger=ledger, comms=EventComms(ledger, emitter), run_id=args.run,
            subject_sha=subject_sha,
        )
        primary_runner = _derive_run_primary_runner(run, attempts)
        if primary_runner:
            options["primary_runner"] = primary_runner
        verify_sha = subject_sha or _git_head(str(work_dir or args.repo or spec.repo_path or "."))
        if verify_sha:
            list_verify = getattr(ledger, "list_verify_result_records", None)
            verify_results = (
                list_verify(args.run, subject_sha=verify_sha)
                if callable(list_verify)
                else ledger.list_verify_results(args.run, subject_sha=verify_sha)
            )
            verify_summary = delivery._summarize_ledger_verify_results(
                verify_results,
                subject_sha=verify_sha,
                expected_command=str(getattr(spec, "verify_command", "") or "").strip(),
                safety_command=str(getattr(getattr(spec, "qa_policy", None), "safety_command", "") or "").strip(),
            )
            if verify_summary is not None:
                options["gates"] = {"verify": verify_summary}
        if resume_arg and not resume_id:
            latest = ledger.latest_delivery_for_run(str(args.run))
            if latest and latest.get("delivery_id"):
                resume_id = str(latest["delivery_id"])
    else:
        ledger = Ledger()
        options["ledger"] = ledger
        spec = ExecutionSpec.from_dict({
            "version": "3.0", "repoPath": args.repo or ".",
            "taskId": new_id("deliver"), "title": "Autonomous delivery",
            "project": Path(args.repo or ".").resolve().name,
        })
    spec = replace(spec, delivery=_overlay_delivery(
        spec.delivery,
        autonomy=args.autonomy,
        target=args.delivery_target,
        target_branch=args.target or None,
        notify_inbox=False if args.no_inbox else None,
        judge_timeout_secs=judge_timeout,
    ))
    ui_gate = _closeout_ui_gate(args, spec, ledger, run)
    result = delivery.deliver_run(
        spec, repo_path=args.repo or spec.repo_path, work_dir=work_dir, work_branch=branch,
        target_branch=target_branch, plan_only=bool(args.plan), approve=bool(args.approve),
        resume_delivery_id=resume_id, emitter=emitter, ui_gate=ui_gate, **options,
    )
    if ledger is not None and args.run:
        if result.status == "delivered" and result.ok:
            ledger.update_run_status(str(args.run), "completed")
        elif result.status == "needs_human":
            ledger.update_run_status(str(args.run), "blocked")
    if (not args.plan) and str(getattr(result, "status", "") or "") in _DELIVER_TERMINAL_STATUSES:
        _maybe_post_run_review(
            ledger,
            run_id=str(args.run or getattr(result, "run_id", "") or ""),
            delivery_id=str(getattr(result, "delivery_id", "") or ""),
            repo_path=str(args.repo or spec.repo_path or getattr(result, "repo_path", "") or ""),
            delivery_status=str(getattr(result, "status", "") or ""),
            terminal_status=str(getattr(result, "status", "") or ""),
            delivery_inbox_sent=bool(getattr(result, "inbox_notified", False)),
            origin="deliver",
        )
        _maybe_play_completion_sound(
            run_id=str(args.run or getattr(result, "run_id", "") or ""),
            delivery_id=str(getattr(result, "delivery_id", "") or ""),
            terminal_status=str(getattr(result, "status", "") or ""),
            origin="deliver",
        )
    if not args.json_events:
        _output(args, result.to_dict(), None if args.json else _format_delivery_result(result))
    elif args.json:
        emitter.emit("result", **result.to_dict())
    return EXIT_OK if result.ok else EXIT_FAILED


def _format_fleet_node(node) -> str:
    clis = ", ".join(node.available_clis)
    caps = [cap for cap in node.capabilities if cap in _COMPUTE_TOOLS or cap == "xvfb"]
    line = (
        f"{node.host_alias} {'在线' if node.online else '离线'} {node.executor_kind} "
        f"wsl={node.wsl_distro or '-'} arch={node.arch or '-'} "
        f"active={node.active_jobs}/{node.max_concurrent or '?'}"
    )
    if clis:
        line += f" {clis}"
    if caps:
        line += " caps=" + ",".join(caps)
    return line.rstrip()


def cmd_nodes(args: argparse.Namespace) -> int:
    nodes = probe_fleet(include_local=True)
    _output(args, {"nodes": [node.to_dict() for node in nodes]}, "\n".join(_format_fleet_node(node) for node in nodes))
    return EXIT_OK


def _format_compute_node(row: dict[str, Any]) -> str:
    caps = ",".join(str(cap) for cap in row.get("capabilities") or []) or "-"
    state = "excluded" if row.get("excluded") else ("online" if row.get("online") else "offline")
    return (
        f"{row.get('host_alias')} {state} os={row.get('os') or '-'} arch={row.get('arch') or '-'} "
        f"wsl={row.get('wsl_distro') or '-'} slots={row.get('active_slots', 0)}/{row.get('max_slots', 0)} "
        f"caps={caps}"
    )


def _compute_list_rows(nodes) -> list[dict[str, Any]]:
    cfg = compute_pool_config()
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for node in nodes:
        row = node.to_dict()
        row["excluded"] = bool(row.get("excluded"))
        rows.append(row)
        seen.add(str(row.get("host_alias") or "").lower())
    slot_caps = cfg.get("max_slots") if isinstance(cfg.get("max_slots"), dict) else {}
    for pattern in cfg.get("exclude_hosts") or []:
        if str(pattern).lower() in seen:
            continue
        rows.append({
            "host_alias": pattern,
            "online": False,
            "os": "",
            "arch": "",
            "wsl_distro": "",
            "ncpu": None,
            "mem_free_mb": None,
            "disk_free_mb": None,
            "load1": None,
            "gpus": [],
            "capabilities": [],
            "max_slots": int(slot_caps.get(pattern, 0) or 0),
            "active_slots": 0,
            "excluded": True,
            "circuit_open_until": 0.0,
            "last_error": "",
        })
        seen.add(str(pattern).lower())
    return rows


def _format_compute_doctor(report: dict[str, Any]) -> str:
    lines = [str(report.get("summary") or "")]
    for row in report.get("nodes") or []:
        caps = {str(cap).lower() for cap in row.get("capabilities") or []}
        tools = " ".join(f"{name}={'yes' if name in caps else 'no'}" for name in _COMPUTE_TOOLS)
        issues = ",".join(str(item) for item in (row.get("issues") or [])) or "-"
        lines.append(
            f"{row.get('host_alias')} {'ready' if row.get('ready') else 'not-ready'} "
            f"mem={row.get('mem_free_mb')} disk={row.get('disk_free_mb')} "
            f"slots={row.get('max_slots')} issues={issues} {tools}"
        )
    if "sre_alerts" in report:
        lines.append(_format_sre_alert_line(report.get("sre_alerts")))
    return "\n".join(line for line in lines if line)


def _format_sre_alert_line(alerts: Any) -> str:
    sent = skipped = failed = 0
    for item in alerts if isinstance(alerts, list) else []:
        if not isinstance(item, dict):
            failed += 1
            continue
        if item.get("skipped"):
            skipped += 1
        elif item.get("ok"):
            sent += 1
        else:
            failed += 1
    return f"sre_alerts sent={sent} skipped={skipped} failed={failed}"


def _repo_dir(path: str) -> str:
    repo = Path(path).expanduser().resolve()
    if not repo.is_dir():
        raise ValueError(f"仓库目录不存在: {path}")
    return str(repo)


def _compute_run_status(status: str) -> int:
    if status == "pass":
        return EXIT_OK
    if status == "timeout":
        return EXIT_TIMEOUT
    return EXIT_FAILED


def cmd_compute(args: argparse.Namespace) -> int:
    action = args.compute_action
    if action == "list":
        rows = _compute_list_rows(ComputePool().list_nodes())
        _output(args, {"nodes": rows}, "\n".join(_format_compute_node(row) for row in rows) or "(no compute nodes)")
        return EXIT_OK
    if action == "doctor":
        report = ComputePool().doctor(notify_sre=True if getattr(args, "notify_sre", False) else None)
        _emit_redacted(args, report, _format_compute_doctor(report))
        return EXIT_OK if report.get("ok") else EXIT_FAILED
    if action == "run":
        if args.timeout is not None and args.timeout <= 0:
            raise ValueError("--timeout 必须是正整数")
        repo = _repo_dir(args.repo)
        command = _command_text(args)
        host = _normalize_compute_endpoint(args.host or "auto", "--host")
        required = _optional_host_csv(args.require) or []
        limit = _shard_limit(args.shards)
        pool = ComputePool()
        options: dict[str, Any] = {
            "preferred_host": host,
            "required_capabilities": required,
        }
        if args.timeout is not None:
            options["timeout_secs"] = args.timeout
        cfg = compute_pool_config()
        use_cache = (not bool(args.no_cache)) and bool(cfg.get("verify_cache_enabled", True))
        cache_ledger: Ledger | None = None
        tree_sha = ""
        cmd_hash = ""
        env_key = ""
        local_env_key = ""
        cwd_key = ""
        eligible_hosts: set[str] | None = None
        cached_result: ComputeRunResult | None = None
        if use_cache:
            from .resources import (
                _clean_git_tree_sha,
                _pool_eligible_remote_hosts,
                _verify_cache_cwd_key,
                _verify_cache_env_key,
                _verify_cache_hit_valid,
                _verify_cache_store_env_key,
            )
            import platform as _platform

            resolved_git: dict[str, str] = {}
            tree_sha = _clean_git_tree_sha(repo, _resolved=resolved_git)
            if resolved_git.get("commit"):
                options["subject_sha"] = resolved_git["commit"]
            if tree_sha:
                fingerprint = (
                    f"Python {_platform.python_version()} / "
                    f"{_platform.system()} {_platform.release()} {_platform.machine()}"
                )
                cmd_hash = hashlib.sha256(command.strip().encode("utf-8")).hexdigest()
                local_env_key = _verify_cache_env_key(fingerprint)
                eligible_hosts = (
                    _pool_eligible_remote_hosts(pool, cfg)
                    if host.lower() == "auto"
                    else None
                )
                env_key = (
                    local_env_key
                    if host.lower() == "local"
                    else _verify_cache_env_key(
                        fingerprint, remote_host=host, required_capabilities=required,
                        pool_cfg=cfg, fleet_hosts=eligible_hosts,
                    )
                )
                cwd_key = _verify_cache_cwd_key(repo)
                cache_ledger = Ledger()
                hit = cache_ledger.get_verify_cache(
                    tree_sha=tree_sha, cmd_hash=cmd_hash, env_key=env_key, cwd_key=cwd_key,
                )
                if _verify_cache_hit_valid(
                    hit, offload=(host.lower() != "local"), preferred_host=host, eligible_hosts=eligible_hosts,
                ):
                    cached_result = ComputeRunResult(
                        ok=True,
                        status="pass",
                        exit_code=hit.exit_code if hit.exit_code is not None else 0,
                        host=hit.host or host,
                        duration_ms=hit.duration_ms,
                        output=hit.output_tail,
                        output_tail=hit.output_tail,
                        failure_domain="",
                        env_fingerprint=hit.env_fingerprint,
                        failed_targets=list(hit.failed_targets or []),
                        cached=True,
                    )
        if cached_result is not None:
            result = cached_result
        elif limit is None or limit == 1:
            result = pool.run_command(command, repo, **options)
        else:
            shard_opts = dict(options)
            shard_opts["max_shards"] = limit
            try:
                import inspect as _inspect
                params = _inspect.signature(pool.run_sharded_verification).parameters
                if "force_shard" in params or any(
                    p.kind is _inspect.Parameter.VAR_KEYWORD for p in params.values()
                ):
                    shard_opts["force_shard"] = True
            except (TypeError, ValueError):
                pass
            result = pool.run_sharded_verification(command, repo, **shard_opts)
        if cached_result is None and use_cache and tree_sha and cache_ledger is not None and result.ok and result.status == "pass":
            store_env_key = _verify_cache_store_env_key(
                result.host,
                local_env_key=local_env_key,
                requested_host=host,
                fingerprint=fingerprint,
                required_capabilities=required,
                pool_cfg=cfg,
                fleet_hosts=eligible_hosts,
            )
            if store_env_key:
                verified = VerifyResult(
                    check_id="compute-run",
                    command=command,
                    subject_sha=_git_head(repo),
                    status=result.status,
                    exit_code=result.exit_code,
                    duration_ms=result.duration_ms,
                    output_tail=result.output_tail,
                    env_fingerprint=result.env_fingerprint,
                    host=result.host,
                    cached=result.cached,
                    failure_domain=result.failure_domain,
                    failed_targets=list(result.failed_targets),
                )
                cache_ledger.put_verify_cache(
                    tree_sha=tree_sha,
                    cmd_hash=cmd_hash,
                    env_key=store_env_key,
                    cwd_key=cwd_key,
                    result=verified,
                    ttl_secs=int(cfg.get("verify_cache_ttl_secs", 86400)),
                    repo_path=canonical_verify_repo_key(repo),
                )
        payload = result.to_dict()
        payload["cache_bypassed"] = bool(args.no_cache)
        payload["shards"] = "auto" if limit == 0 else limit
        human = f"{result.status} host={result.host or '-'} exit={result.exit_code} {result.duration_ms}ms"
        if result.cached:
            human += " cache=hit"
        elif args.no_cache:
            human += " cache=bypassed"
        if not result.ok and result.output_tail:
            human += "\n" + result.output_tail
        _output(args, payload, human)
        return _compute_run_status(result.status)
    if action == "enable":
        reply = _save_compute_settings(_compute_settings_payload(args, enabled=True))
        pool = (reply.get("state") or {}).get("compute_pool") or {}
        _output(args, reply, f"Saved compute_pool enabled=true mode={pool.get('mode', 'auto')}")
        return EXIT_OK
    if action == "disable":
        reply = _save_compute_settings({"enabled": False})
        _output(args, reply, "Saved compute_pool enabled=false mode=off")
        return EXIT_OK
    if action == "clear-cache":
        repo = str(Path(args.repo).expanduser().resolve()) if args.repo else ""
        ledger = Ledger()
        repo_key = canonical_verify_repo_key(repo) if repo else ""
        deleted = int(ledger.clear_verify_cache(repo_path=repo_key) or 0)
        payload = {"deleted": deleted, "repo": repo, **ledger.verify_cache_stats()}
        _output(args, payload, f"cleared {deleted} verify_cache entries")
        return EXIT_OK
    if action == "test-sre":
        result = sre_bridge.SreReporter().send_test_alert(host_alias=str(getattr(args, "host", "") or "local"))
        payload = {
            key: result.to_dict().get(key)
            for key in ("ok", "skipped", "status_code", "event_id", "reason", "error")
        }
        human = (
            f"sre test ok={str(bool(payload.get('ok'))).lower()} "
            f"skipped={str(bool(payload.get('skipped'))).lower()} "
            f"status={payload.get('status_code')} "
            f"event_id={payload.get('event_id') or '-'} "
            f"reason={payload.get('reason') or '-'}"
        )
        if payload.get("error"):
            human += f" error={payload['error']}"
        _emit_redacted(args, payload, human)
        return EXIT_OK if result.ok else EXIT_FAILED
    raise ValueError(f"未知 compute 子命令: {action}")


def cmd_verify(args: argparse.Namespace) -> int:
    work = _repo_dir(args.repo)
    command = _command_text(args)
    host = _normalize_compute_endpoint(args.host, "--host", allow_empty=True) if args.host else ""
    limit = _shard_limit(args.shards)
    kwargs: dict[str, Any] = {
        "subject_sha": _git_head(work),
        "verify_host": host,
        "use_cache": not bool(args.no_cache),
    }
    if limit is not None:
        kwargs["shard"] = limit != 1
        if limit != 1:
            kwargs["max_shards"] = limit
    result = ResourceManager(Ledger()).run_verification(command, work, **kwargs)
    human = f"{result.status} host={result.host} exit={result.exit_code}"
    _output(args, result.to_dict(), human)
    return _compute_run_status(result.status)


def cmd_sync_nodes(args: argparse.Namespace) -> int:
    nodes = probe_fleet(include_local=False)
    hosts = set(_csv(args.hosts))
    if hosts:
        unknown = hosts - {name for node in nodes for name in (node.host_alias, node.id)}
        if unknown:
            raise ValueError("未知主机 " + ", ".join(sorted(unknown)))
        nodes = [node for node in nodes if node.host_alias in hosts or node.id in hosts]
    else:
        raw_skip = load_user_config().get("sync_skip_patterns")
        skip_patterns = tuple(
            str(p).strip() for p in raw_skip if isinstance(p, str) and p.strip()
        ) if isinstance(raw_skip, list) else ()
        if skip_patterns:
            nodes = [
                node for node in nodes
                if not _skip_alias(node.host_alias, skip_patterns) and not _skip_alias(node.id, skip_patterns)
            ]
    result = sync_hflow_to_nodes(str(_bundle_path()), nodes) if nodes else {}
    _output(args, result, "\n".join(
        f"[{'OK' if record.get('ok') else 'FAIL'}] {host} {record.get('error') or ''}".rstrip()
        for host, record in result.items()
    ))
    return EXIT_OK if all(record.get("ok") for record in result.values()) else EXIT_FAILED


def _bundle_path() -> Path:
    installed = shutil.which("hflow")
    candidates = [Path(sys.argv[0]), Path(__file__).resolve().parents[2] / "dist" / "hflow"]
    if installed:
        candidates.append(Path(installed))
    for path in candidates:
        if path.is_file():
            with path.open("rb") as source:
                source.readline(128)
                if source.readline(128).startswith(b"HFLOW_BUILD_MANIFEST = "):
                    return path.resolve()
    raise ValueError("需要可同步的单文件 hflow，请先生成 dist/hflow")


def _normalize_stats_group_by(group_by: str) -> str:
    raw = str(group_by or "runner")
    if raw in ("slot-model", "slot_model"):
        return "slot_model"
    return raw


def _slot_model_stats_ready(stats: dict[str, Any]) -> bool:
    return any("|" in str(key) for key in stats)


def _runner_telemetry_rows(*, days: float = 7.0) -> list[Any]:
    window_secs = max(0.0, float(days)) * 86400.0
    current = time.time()
    cutoff = current - window_secs
    sql = (
        "SELECT runner_id, cli, model_id, model_family, ok, verify_passed, "
        "failure_domain, duration_secs, recorded_at "
        "FROM runner_telemetry WHERE recorded_at >= ? "
        "ORDER BY recorded_at DESC, id DESC"
    )
    path = default_ledger_path()
    if not path.is_file():
        return []
    try:
        ledger = Ledger()
        all_fn = getattr(ledger, "_all", None)
        if callable(all_fn):
            return list(all_fn(sql, (cutoff,)))
    except Exception:
        pass
    try:
        with sqlite3.connect(str(path)) as db:
            db.row_factory = sqlite3.Row
            return list(db.execute(sql, (cutoff,)).fetchall())
    except Exception:
        return []


def _regroup_slot_model_stats(rows: list[Any], *, max_samples_per_key: int = 50) -> dict[str, RunnerTelemetryStats]:
    current = time.time()
    grouped: dict[str, list[Any]] = {}
    for row in rows:
        model_id = str(row["model_id"] or "").strip()
        if not model_id:
            continue
        runner_id = str(row["runner_id"] or "")
        cli = str(row["cli"] or "")
        key = f"{runner_id}|{cli}:{model_id}"
        bucket = grouped.setdefault(key, [])
        if len(bucket) < max_samples_per_key:
            bucket.append(row)

    stats: dict[str, RunnerTelemetryStats] = {}
    prior_alpha = 2.0
    prior_mean = 0.75
    half_life_days = 3.5
    for key, items in grouped.items():
        total = len(items)
        ok_count = 0
        verify_total = 0
        verify_pass_count = 0
        dur_sum = 0.0
        dur_count = 0
        w_sum = 0.0
        wy_sum = 0.0
        domain_counts: dict[str, int] = {}
        recent_failures = 0
        for idx, row in enumerate(items):
            ok = bool(row["ok"])
            vp = row["verify_passed"]
            if ok:
                ok_count += 1
            if vp is not None:
                verify_total += 1
                if vp:
                    verify_pass_count += 1
            dur_val = float(row["duration_secs"] or 0.0)
            if dur_val > 0.0:
                dur_sum += dur_val
                dur_count += 1
            age_days = max(0.0, (current - float(row["recorded_at"])) / 86400.0)
            weight = 0.5 ** (age_days / half_life_days)
            outcome = 1.0 if (ok and vp != 0) else (0.5 if ok else 0.0)
            w_sum += weight
            wy_sum += weight * outcome
            if idx < 5 and not ok:
                recent_failures += 1
            dom = str(row["failure_domain"] or "").strip()
            if dom:
                domain_counts[dom] = domain_counts.get(dom, 0) + 1
        reliability = (prior_alpha * prior_mean + wy_sum) / (prior_alpha + w_sum)
        degraded = total >= 5 and reliability < 0.45 and recent_failures >= 3
        top_domain = max(domain_counts.items(), key=lambda kv: (kv[1], kv[0]))[0] if domain_counts else ""
        latest = items[0]
        stats[key] = RunnerTelemetryStats(
            key=key,
            cli=str(latest["cli"] or ""),
            model_id=str(latest["model_id"] or ""),
            model_family=str(latest["model_family"] or "unknown"),
            total=total,
            ok_count=ok_count,
            verify_total=verify_total,
            verify_pass_count=verify_pass_count,
            recent_failures=recent_failures,
            avg_duration_secs=round(dur_sum / dur_count, 2) if dur_count else 0.0,
            reliability=round(reliability, 4),
            degraded=degraded,
            top_failure_domain=top_domain,
            last_recorded_at=float(latest["recorded_at"] or 0.0),
        )
    return stats


def _load_optional_telemetry(*, days: float = 7.0, group_by: str = "runner") -> dict[str, Any]:
    if not default_ledger_path().is_file():
        return {}
    try:
        return Ledger().summarize_runner_telemetry(
            window_secs=max(0.0, float(days)) * 86400.0,
            group_by=group_by,
        )
    except Exception:
        return {}


def _load_slot_model_telemetry(*, days: float = 7.0) -> dict[str, Any]:
    stats = _load_optional_telemetry(days=days, group_by="slot_model")
    if _slot_model_stats_ready(stats):
        return stats
    alias_stats = _load_optional_telemetry(days=days, group_by="slot-model")
    if _slot_model_stats_ready(alias_stats):
        return alias_stats
    rows = _runner_telemetry_rows(days=days)
    if not rows:
        return stats or alias_stats or {}
    try:
        return _regroup_slot_model_stats(rows)
    except Exception:
        return stats or alias_stats or {}


_DRIFT_HINTS = {
    "new_flagship": "发现新旗舰模型。请人工评估后再 pin 或保持自适应，系统不会自动改 pin。",
    "pin_lag": "当前 pin 落后或已不在目录。请人工核对后 unpin 或改 pin，系统不会自动改 pin。",
    "literal_lock": "槽位 include_patterns 被字面量锁死。可切换 adaptive 或放宽通配，系统不会自动改 pin。",
    "retiring": "模型即将或已经退役。请人工迁移，系统不会自动改 pin。",
    "upgrade_available": "存在可升级模型。请人工确认后再迁移，系统不会自动改 pin。",
    "hidden_default": "目录默认模型被隐藏或与解析结果不一致。请人工核对，系统不会自动改 pin。",
}


def _detect_model_drifts(stack: Any = None, *, cli: str | None = None) -> list[dict[str, Any]]:
    fn = getattr(model_stack, "detect_model_drifts", None)
    if not callable(fn):
        return []
    kwargs: dict[str, Any] = {}
    if cli:
        kwargs["cli"] = cli
    try:
        result = fn(stack, **kwargs) if stack is not None else (fn(**kwargs) if kwargs else fn())
    except TypeError:
        try:
            result = fn()
        except Exception:
            return []
    if not result:
        return []
    return [item for item in result if isinstance(item, dict)]


def _drift_hints(drifts: list[dict[str, Any]]) -> list[str]:
    hints: list[str] = []
    seen: set[str] = set()
    for item in drifts:
        kind = str(item.get("kind") or "")
        if kind in seen:
            continue
        seen.add(kind)
        hints.append(_DRIFT_HINTS.get(kind, "请人工核对模型漂移，系统不会自动修改 pin。"))
    if not hints:
        hints.append("未检测到漂移。系统不会自动修改 pin。")
    return hints


def _format_drifts(drifts: list[dict[str, Any]]) -> list[str]:
    lines = [f"[Drifts] {len(drifts)}"]
    for item in drifts:
        lines.append(
            f"  [{item.get('severity') or '-'}] {item.get('kind') or '-'} "
            f"{item.get('cli') or '-'} {item.get('slot') or '-'} "
            f"{item.get('model_id') or '-'} -> {item.get('target_model') or '-'} "
            f"{item.get('message') or ''}".rstrip()
        )
    lines.append("安全迁移提示：仅展示建议，不会自动修改 pin。")
    for hint in _drift_hints(drifts):
        lines.append(f"  - {hint}")
    return lines


def _executor_list_row(manifest: Any) -> dict[str, Any]:
    data = executor_manifest.manifest_to_dict(manifest)
    probes = data.get("capability_probes") if isinstance(data.get("capability_probes"), dict) else {}
    return {
        "cli": data.get("cli"),
        "source": data.get("source"),
        "bin": data.get("bin"),
        "default_family": data.get("default_family"),
        "quota_bucket": data.get("quota_bucket"),
        "supports_readonly": data.get("supports_readonly"),
        "supports_add_dir": data.get("supports_add_dir"),
        "deprecated_flags": list(probes.get("deprecated_flags") or []),
        "runtime_reject_flags": list(probes.get("runtime_reject_flags") or []),
    }


def _format_executors_list(rows: list[dict[str, Any]]) -> str:
    lines = ["=== hflow executors list ==="]
    for row in rows:
        readonly = row.get("supports_readonly")
        add_dir = row.get("supports_add_dir")
        deprecated = ",".join(row.get("deprecated_flags") or []) or "-"
        reject = ",".join(row.get("runtime_reject_flags") or []) or "-"
        lines.append(
            f"  {row.get('cli')}  source={row.get('source')}  bin={row.get('bin')}  "
            f"family={row.get('default_family')}  quota={row.get('quota_bucket')}  "
            f"readonly={readonly}  add-dir={add_dir}  deprecated={deprecated}  reject={reject}"
        )
    if len(lines) == 1:
        lines.append("  (none)")
    return "\n".join(lines)


def _executor_binary_available(bin_name: str) -> bool:
    raw = str(bin_name or "").strip()
    if not raw:
        return False
    path = Path(raw).expanduser()
    if path.is_file():
        return True
    return shutil.which(raw) is not None


def _probe_result_dict(result: Any, *, cli: str, model_id: str, sandbox_mode: str) -> dict[str, Any]:
    if hasattr(result, "to_dict") and callable(result.to_dict):
        payload = result.to_dict()
        if isinstance(payload, dict):
            return payload
    if isinstance(result, dict):
        return dict(result)
    return {
        "ok": False,
        "cli": cli,
        "model_id": model_id,
        "sandbox_mode": sandbox_mode,
        "returncode": None,
        "reason": "invalid_probe_result",
    }


def _format_executors_probe(payload: dict[str, Any]) -> str:
    return (
        f"probe cli={payload.get('cli') or '-'} sandbox={payload.get('sandbox_mode') or '-'} "
        f"ok={payload.get('ok')} returncode={payload.get('returncode')} "
        f"reason={payload.get('reason') or '-'}"
    )


def _format_adapt_event(item: dict[str, Any]) -> str:
    """Render one adapt event using the fields actually stored in events.jsonl."""
    when = str(item.get("created_at") or item.get("ts") or item.get("time") or "").strip()
    kind = str(item.get("kind") or item.get("signal_kind") or item.get("type") or item.get("event") or "-").strip() or "-"
    cli_name = str(item.get("cli") or "-").strip() or "-"
    bits = [when, kind, f"cli={cli_name}"]
    slot = str(item.get("slot") or "").strip()
    if slot:
        bits.append(f"slot={slot}")
    model_id = str(item.get("model_id") or "").strip()
    if model_id:
        bits.append(f"model={model_id}")
    status = str(item.get("status") or "").strip()
    if status:
        bits.append(f"status={status}")
    detail = str(item.get("detail") or item.get("reason") or item.get("message") or "").strip()
    if detail:
        bits.append(detail)
    flags = item.get("flags")
    if isinstance(flags, list):
        shown = [str(flag).strip() for flag in flags if str(flag).strip()]
        if shown:
            bits.append("flags=" + ",".join(shown))
    return "  " + " ".join(bit for bit in bits if bit)


def _format_executors_events(payload: dict[str, Any]) -> str:
    lines = [f"=== hflow executors events ({payload.get('count', 0)}) ==="]
    events = payload.get("events") or []
    if not events:
        lines.append("  (none)")
        return "\n".join(lines)
    for item in events:
        if isinstance(item, dict):
            lines.append(_format_adapt_event(item))
        else:
            lines.append(f"  {item}")
    return "\n".join(lines)


def _cmd_executors_probe(args: argparse.Namespace, manifests: dict[str, Any]) -> int:
    name = executor_manifest.canonical_cli_name(args.cli)
    manifest = manifests.get(name)
    if manifest is None:
        raise ValueError(f"未知执行器: {args.cli}")
    bin_name = str(getattr(manifest, "bin", "") or name)
    help_argv = tuple(getattr(manifest, "help_argv", ()) or ())
    if not help_argv:
        help_argv = ("--help",)
    cmd = [bin_name, *[str(part) for part in help_argv]]
    model_id = str(getattr(args, "model", "") or "").strip()
    sandbox = str(getattr(args, "sandbox", "shadow") or "shadow").strip().lower() or "shadow"
    if sandbox not in ("shadow", "host"):
        sandbox = "shadow"
    if not _executor_binary_available(bin_name):
        payload = {
            "ok": False,
            "cli": name,
            "model_id": model_id,
            "sandbox_mode": sandbox,
            "returncode": None,
            "reason": "binary_missing",
        }
        _output(args, payload, _format_executors_probe(payload))
        return EXIT_FAILED
    if sandbox == "host":
        hf_home = hflow_home()
        before = _call_with_signature(shadow_sandbox.snapshot_all_host_cli_homes_meta, hflow_home=hf_home)
        try:
            proc = subprocess.run(
                cmd,
                env={**os.environ, "NO_UPDATE_NOTIFIER": "1", **manifest.isolation.disable_autoupdate_env},
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=30,
                check=False,
            )
            ok = proc.returncode == 0
            payload = {
                "ok": ok,
                "cli": name,
                "model_id": model_id,
                "sandbox_mode": "host",
                "returncode": proc.returncode,
                "reason": "" if ok else f"exit_{proc.returncode}",
                "stdout": proc.stdout or "",
                "stderr": proc.stderr or "",
            }
        except subprocess.TimeoutExpired as exc:
            payload = {
                "ok": False,
                "cli": name,
                "model_id": model_id,
                "sandbox_mode": "host",
                "returncode": None,
                "reason": "timeout",
                "stdout": str(getattr(exc, "stdout", "") or ""),
                "stderr": str(getattr(exc, "stderr", "") or ""),
            }
        except OSError as exc:
            payload = {
                "ok": False,
                "cli": name,
                "model_id": model_id,
                "sandbox_mode": "host",
                "returncode": None,
                "reason": f"os_error:{exc.__class__.__name__}",
            }
        except (UnicodeError, ValueError) as exc:
            payload = {
                "ok": False,
                "cli": name,
                "model_id": model_id,
                "sandbox_mode": "host",
                "returncode": None,
                "reason": f"probe_error:{exc.__class__.__name__}",
            }
        finally:
            after = _call_with_signature(shadow_sandbox.snapshot_all_host_cli_homes_meta, hflow_home=hf_home)
        comparison = shadow_sandbox.compare_host_cli_home_meta(before, after)
        payload["host_untouched"] = comparison["host_untouched"]
        if not payload["host_untouched"]:
            reason = "host_cli_home_truncated" if comparison["truncated"] else "host_cli_home_mutated"
            payload.update(ok=False, reason=reason)
    else:
        result = _call_with_signature(
            shadow_sandbox.run_shadow_probe,
            name,
            cmd,
            model_id=model_id,
            hflow_home=hflow_home(),
        )
        payload = _probe_result_dict(result, cli=name, model_id=model_id, sandbox_mode="shadow")
        payload.setdefault("cli", name)
        payload.setdefault("model_id", model_id)
        payload.setdefault("sandbox_mode", "shadow")
    _output(args, payload, _format_executors_probe(payload))
    return EXIT_OK if payload.get("ok") else EXIT_FAILED


def cmd_executors(args: argparse.Namespace) -> int:
    action = getattr(args, "executors_action", None)
    if action == "events":
        cli_filter = str(getattr(args, "cli", "") or "").strip() or None
        try:
            limit = int(getattr(args, "limit", 50))
        except (TypeError, ValueError):
            limit = 50
        events = _call_with_signature(
            adapt_hooks.list_adapt_events,
            hflow_home=hflow_home(),
            cli=cli_filter,
            limit=limit,
        )
        if events is None:
            event_rows: list[Any] = []
        elif isinstance(events, list):
            event_rows = events
        else:
            try:
                event_rows = list(events)
            except TypeError:
                event_rows = []
        payload = {
            "ok": True,
            "count": len(event_rows),
            "events": event_rows,
            "cli": cli_filter or "",
            "limit": limit,
        }
        _output(args, payload, _format_executors_events(payload))
        return EXIT_OK
    manifests = executor_manifest.load_executor_manifests(hflow_home=hflow_home(), config=load_user_config())
    if action == "list":
        rows = [_executor_list_row(manifest) for manifest in manifests.values()]
        payload = {"ok": True, "count": len(rows), "executors": rows}
        _output(args, payload, _format_executors_list(rows))
        return EXIT_OK
    if action == "show":
        name = executor_manifest.canonical_cli_name(args.cli)
        manifest = manifests.get(name)
        if manifest is None:
            raise ValueError(f"未知执行器: {args.cli}")
        payload = executor_manifest.manifest_to_dict(manifest)
        _output(args, payload, json.dumps(payload, ensure_ascii=False, indent=2))
        return EXIT_OK
    if action == "probe":
        return _cmd_executors_probe(args, manifests)
    raise ValueError(f"未知 executors 子命令: {action}")


def _format_models_doctor(diag: dict[str, Any]) -> str:
    lines = ["=== hflow models doctor ==="]
    updated = diag.get("catalog_updated_at") or "none"
    exp = "expired" if diag.get("catalog_expired") else "fresh"
    lines.append(f"Catalog: present={diag.get('catalog_present')} updated_at={updated} ({exp})")

    clis = diag.get("clis") or {}
    if clis:
        lines.append("\n[CLIs]")
        for cli_name, info in clis.items():
            tag = "OK" if info.get("ok") else "MISS"
            ver = f" ({info['version']})" if info.get("version") else ""
            detail = (
                f"{info.get('model_count', 0)} models"
                + (f", default={info['default_model']}" if info.get("default_model") else "")
                if info.get("ok")
                else (info.get("error") or "unavailable")
            )
            lines.append(f"  [{tag:<8}] {cli_name:<14}{ver} -> {detail}")

    adapted_map = {item["slot"]: item for item in (diag.get("adapted_slots") or [])}
    degraded_set = set(diag.get("degraded_slots") or ())
    lines.append("\n[Slots]")
    for slot in diag.get("slots") or []:
        name = slot["slot"]
        model_display = slot.get("effective_model") or slot.get("model_id") or "(native)"
        if slot.get("warning"):
            tag = "PIN-WARN"
        elif name in adapted_map:
            tag = "ADAPTED"
        elif clis and slot.get("cli") in clis and not clis[slot["cli"]].get("ok"):
            tag = "MISS"
        else:
            tag = "OK"
        extra = f" [{slot.get('source', '')}]"
        if name in degraded_set:
            extra += " [DEGRADED]"
        if name in adapted_map:
            extra += f" ({adapted_map[name]['from']} -> {adapted_map[name]['to']})"
        if slot.get("warning"):
            extra += f" — {slot['warning']}"
        lines.append(f"  [{tag:<8}] {name:<14} ({slot.get('model_family', 'unknown')}) -> {model_display}{extra}")

    race_fams = diag.get("race_families") or []
    audit_fams = diag.get("audit_families") or []
    lines.append(
        f"\nHeterogeneity: race={'READY' if diag.get('heterogeneous_race_ready') else 'LIMITED'} "
        f"({', '.join(race_fams) or 'none'}) | "
        f"audit={'READY' if diag.get('heterogeneous_audit_ready') else 'LIMITED'} "
        f"({', '.join(audit_fams) or 'none'})"
    )
    lines.append("")
    lines.extend(_format_drifts(list(diag.get("drifts") or [])))
    return "\n".join(lines)


def _slot_pin_map(stack: Any) -> dict[str, str]:
    pins: dict[str, str] = {}
    raw_pins: Any = None
    try:
        ms_cfg = stack._ms_config()
        if hasattr(ms_cfg, "get"):
            raw_pins = ms_cfg.get("pins")
    except Exception:
        raw_pins = None
    if not isinstance(raw_pins, dict):
        try:
            cfg = load_user_config()
            ms_cfg = cfg.get("model_stack") if isinstance(cfg, dict) else None
            raw_pins = ms_cfg.get("pins") if isinstance(ms_cfg, dict) else None
        except Exception:
            raw_pins = None
    if isinstance(raw_pins, dict):
        for key, value in raw_pins.items():
            if isinstance(value, str) and value.strip():
                pins[model_stack.canonical_slot(str(key))] = value.strip()
    return pins


def _slot_policy(rule: Any, *, pinned: bool) -> str:
    if rule is not None:
        fn = getattr(rule, "effective_policy", None)
        if callable(fn):
            try:
                policy = fn(pinned=pinned)
            except TypeError:
                try:
                    policy = fn()
                except Exception:
                    policy = ""
            except Exception:
                policy = ""
            text = str(policy or "").strip()
            if text:
                return text
    if pinned:
        return "pin"
    if rule is not None and bool(getattr(rule, "prefer_native", False)):
        return "native"
    if rule is not None and (
        str(getattr(rule, "lineage", "") or "").strip()
        or tuple(getattr(rule, "subfamilies", ()) or ())
        or tuple(getattr(rule, "include_patterns", ()) or ())
    ):
        return "track_family"
    return "track_latest"


def _annotate_slot_policies(stack: Any, slot_dicts: list[dict[str, Any]]) -> None:
    try:
        rules = stack.rules()
    except Exception:
        rules = {}
    pins = _slot_pin_map(stack)
    for item in slot_dicts:
        name = str(item.get("slot") or "")
        rule = rules.get(name) if isinstance(rules, dict) else None
        pinned = bool(item.get("pinned")) or bool(pins.get(name))
        item["policy"] = _slot_policy(rule, pinned=pinned)
        if rule is None:
            continue
        for field in ("lineage", "previous_stable", "canary_model"):
            value = getattr(rule, field, None)
            if value:
                item[field] = value


def _models_stale_auto_refresh_enabled() -> bool:
    """Workers must not probe CLIs. Explicit full refresh is a separate path."""
    return not bool(os.environ.get("HFLOW_WORKER"))


def _models_reader(*, full_refresh: bool = False) -> tuple[model_stack.ModelStack, list[str]]:
    """Load a show/diff stack, refreshing only TTL- or mtime-stale catalog CLIs."""
    enabled = _models_stale_auto_refresh_enabled() and not full_refresh
    stale: list[str] = []
    if enabled:
        catalog = model_stack.load_catalog()
        if catalog is not None:
            stale = [str(name) for name in model_stack.stale_catalog_clis(catalog) if str(name).strip()]
    return model_stack.ModelStack(auto_refresh_stale=enabled), stale


def _format_stale_catalog_note(stale: list[str]) -> str:
    if not stale:
        return ""
    return "Stale catalog entries: " + ", ".join(stale) + " (auto-refresh attempted)"


def _format_slot_policies(slot_dicts: list[dict[str, Any]]) -> str:
    lines = ["[Policies]"]
    for item in slot_dicts:
        lines.append(f"{item.get('slot') or '-'} policy={item.get('policy') or '-'}")
    return "\n".join(lines)


def _render_models_table(headers: tuple[str, ...], rows: list[list[str]]) -> str:
    widths = [len(h) for h in headers]
    for row in rows:
        for idx, cell in enumerate(row):
            if idx < len(widths):
                widths[idx] = max(widths[idx], len(cell))
    sep = "  "
    lines = [
        sep.join(h.ljust(widths[i]) for i, h in enumerate(headers)).rstrip(),
        sep.join("-" * widths[i] for i in range(len(headers))).rstrip(),
    ]
    for row in rows:
        lines.append(
            sep.join((row[i] if i < len(row) else "").ljust(widths[i]) for i in range(len(headers))).rstrip()
        )
    return "\n".join(lines)


def _format_register_command(cli_name: str, model_id: str, *, force: bool = False) -> str:
    cmd = f"hflow models register {shlex.quote(cli_name)} {shlex.quote(model_id)}"
    return f"{cmd} --force" if force else cmd


def _format_unregistered_models_table(
    items: list[dict[str, Any]],
    *,
    catalog_present: bool = True,
) -> str:
    if not items:
        if not catalog_present:
            return "(no cached catalog; run 'hflow models refresh' or pass --refresh)"
        return "未发现未注册的新模型（如包含 fast 或已禁用模型，可附加 --include-fast / --include-disabled，或使用 --refresh 刷新目录）。"
    headers = ("CLI", "MODEL", "FAMILY", "SUGGESTED_SLOT", "TIER", "COMMAND")
    rows: list[list[str]] = []
    any_force = False
    for item in items:
        cli_name = str(item.get("cli") or "")
        model_id = str(item.get("model_id") or "")
        family = str(item.get("family") or "-")
        suggested_slot = str(item.get("suggested_slot") or "-")
        suggested_tier = str(item.get("suggested_tier") or "-")
        needs_force = bool(item.get("requires_force") or item.get("disabled"))
        if needs_force:
            any_force = True
        model_label = f"{model_id} [disabled]" if (model_id and needs_force) else (model_id or "-")
        command = _format_register_command(cli_name, model_id, force=needs_force)
        rows.append([cli_name or "-", model_label, family, suggested_slot, suggested_tier, command])
    first = items[0]
    first_cli = str(first.get("cli") or "")
    first_mid = str(first.get("model_id") or "")
    first_needs_force = bool(first.get("requires_force") or first.get("disabled"))
    first_cmd = _format_register_command(first_cli, first_mid, force=first_needs_force)
    first_shorthand = f"hflow models register {shlex.quote(f'{first_cli}:{first_mid}')}"
    if first_needs_force:
        first_shorthand = f"{first_shorthand} --force"
    note = (
        "\n注：标有 [disabled] 的模型在配置中已禁用，注册需附加 --force。"
        if any_force
        else ""
    )
    return (
        _render_models_table(headers, rows)
        + note
        + "\n\n一键注册示例：\n"
        + f"  {first_cmd}\n"
        + f"  {first_shorthand} --dry-run"
    )


def _parse_register_target(target: str | None, model_id: str | None) -> tuple[str, str]:
    raw_target = str(target or "").strip()
    raw_model = str(model_id or "").strip()
    if model_id is not None and not raw_model:
        raise ValueError(
            "用法错误：model_id 不能为空；请提供 `<cli> <model_id>` 或 `<cli>:<model_id>`。"
        )
    if not raw_model and ":" in raw_target:
        cli_name, mid = raw_target.split(":", 1)
        cli_name = cli_name.strip()
        mid = mid.strip()
    else:
        cli_name = raw_target
        mid = raw_model
    if ":" in cli_name:
        raise ValueError(
            "参数格式错误：已使用 `<cli>:<model_id>` 简写时请不要再传入第二个位置参数；"
            "用法：`hflow models register <cli> <model_id>` 或 `hflow models register <cli>:<model_id>`。"
        )
    if not cli_name or not mid:
        raise ValueError(
            "用法错误：请提供 `<cli> <model_id>` 或 `<cli>:<model_id>`"
            "（例如 `hflow models register agy gemini-helium-xhigh` 或 `hflow models register agy:gemini-helium-xhigh`）；"
            "查看未注册新模型请运行 `hflow models register --discover`。"
        )
    return cli_name, mid


def _register_cli_filter_raw(args: argparse.Namespace) -> str | None:
    raw_cli = getattr(args, "cli", None)
    if raw_cli is None:
        raw_cli = getattr(args, "show_cli", None)
    return raw_cli


def _validate_register_mode_flags(
    args: argparse.Namespace,
    *,
    discover_flag: bool,
    has_positionals: bool,
    discover_mode: bool,
) -> None:
    if discover_flag and has_positionals:
        raise ValueError(
            "用法错误：`--discover` 不能与位置参数 target/model_id 同时使用；"
            "查看未注册新模型请运行 `hflow models register --discover`，"
            "直接注册请去掉 `--discover` 并提供 `<cli> <model_id>` 或 `<cli>:<model_id>`。"
        )
    if discover_mode:
        conflicting: list[str] = []
        if getattr(args, "slot", None) is not None:
            conflicting.append("--slot")
        if getattr(args, "tier", None) is not None or getattr(args, "show_tier", None) is not None:
            conflicting.append("--tier")
        if getattr(args, "policy", None) is not None:
            conflicting.append("--policy")
        if getattr(args, "extra_tier", None) is not None:
            conflicting.append("--extra-tier")
        if bool(getattr(args, "prepend", False)):
            conflicting.append("--prepend")
        if bool(getattr(args, "no_tier", False)):
            conflicting.append("--no-tier")
        if getattr(args, "include_pattern", None) is not None:
            conflicting.append("--include-pattern")
        if bool(getattr(args, "overwrite", False)):
            conflicting.append("--overwrite")
        if bool(getattr(args, "force", False)):
            conflicting.append("--force")
        if bool(getattr(args, "dry_run", False)):
            conflicting.append("--dry-run")
        if conflicting:
            flags = "、".join(conflicting)
            raise ValueError(
                f"用法错误：发现模式不能使用注册专用参数 {flags}；"
                "请去掉这些参数，或提供 `<cli> <model_id>` 进行直接注册。"
            )
        return
    conflicting = []
    if getattr(args, "cli", None) is not None or getattr(args, "show_cli", None) is not None:
        conflicting.append("--cli")
    if bool(getattr(args, "include_fast", False)):
        conflicting.append("--include-fast")
    if bool(getattr(args, "include_disabled", False)):
        conflicting.append("--include-disabled")
    if conflicting:
        flags = "、".join(conflicting)
        raise ValueError(
            f"用法错误：直接注册不能使用发现专用参数 {flags}；"
            "这些参数仅在发现模式（`hflow models register --discover`）下有效。"
        )


def _format_register_result(res: dict[str, Any]) -> str:
    dry_run = bool(res.get("dry_run"))
    prefix = "[DRY-RUN] " if dry_run else ""
    slot = str(res.get("slot") or "-")
    cli_name = str(res.get("cli") or "-")
    model_id = str(res.get("model_id") or "-")
    tier = str(res.get("tier") or "-")
    policy = str(res.get("policy") or "-")
    tiers_updated = [str(t) for t in (res.get("tiers_updated") or []) if str(t)]
    tiers_txt = ", ".join(tiers_updated) if tiers_updated else "(none)"
    lines = [
        f"{prefix}Registered {slot} ({cli_name}) -> {model_id}",
        f"  tier={tier}  policy={policy}  tiers_updated={tiers_txt}  dry_run={dry_run}",
    ]
    resolved = res.get("resolved") if isinstance(res.get("resolved"), dict) else {}
    resolved_source = str(resolved.get("source") or "").strip()
    resolved_model = str(resolved.get("effective_model") or resolved.get("model_id") or "").strip()
    if resolved_source and (resolved_source != "pin" or (resolved_model and resolved_model != model_id)):
        lines.append(f"  resolved={resolved_model or '(unavailable)'} (source={resolved_source})")
    if dry_run:
        lines.append("  mode=dry-run（仅预览，未写入 config.json）")
    elif res.get("config_path"):
        lines.append(f"  config={res['config_path']}")
    warning = str(res.get("warning") or "").strip()
    if warning:
        lines.append(f"Warning: {warning}")
    resolved_warning = str(resolved.get("warning") or "").strip()
    if resolved_warning and resolved_warning not in warning:
        lines.append(f"Warning: {resolved_warning}")
    return "\n".join(lines)


def cmd_models(args: argparse.Namespace) -> int:
    action = getattr(args, "models_action", None) or "show"
    args.json = bool(getattr(args, "json", False) or getattr(args, "show_json", False))

    if action == "show":
        cli_filter = getattr(args, "cli", None) or getattr(args, "show_cli", None)
        tier_filter = getattr(args, "tier", None) or getattr(args, "show_tier", None)
        do_refresh = bool(getattr(args, "refresh", False) or getattr(args, "show_refresh", False))
        verbose = bool(getattr(args, "verbose", False) or getattr(args, "show_verbose", False))
        stack, stale = _models_reader(full_refresh=do_refresh)
        telemetry = {
            **_load_optional_telemetry(group_by="runner"),
            **_load_optional_telemetry(group_by="model"),
        }
        slots = stack.resolve_all(
            cli=cli_filter,
            tier=tier_filter,
            telemetry=telemetry,
            refresh=do_refresh,
        )
        cat = stack.catalog(refresh=False)
        slot_dicts = [s.to_dict() for s in slots]
        _annotate_slot_policies(stack, slot_dicts)
        payload = {
            "catalog_present": cat is not None,
            "catalog_updated_at": cat.updated_at if cat is not None else "",
            "stale_auto_refresh": not do_refresh and _models_stale_auto_refresh_enabled(),
            "stale_clis": stale,
            "slots": slot_dicts,
        }
        human = model_stack.format_slots_table(slots, telemetry=telemetry, verbose=verbose, catalog=cat)
        human = human + "\n" + _format_slot_policies(slot_dicts)
        note = _format_stale_catalog_note(stale)
        if note:
            human = human + "\n" + note
        _output(args, payload, human)
        return EXIT_OK

    if action == "refresh":
        stack_before = model_stack.ModelStack()
        before = stack_before.resolve_all(refresh=False)
        clis = getattr(args, "cli", None) or None
        cat = model_stack.refresh_catalog(clis=clis)
        stack_after = model_stack.ModelStack(catalog=cat)
        after = stack_after.resolve_all(refresh=False)
        diffs = model_stack.diff_resolutions(before, after, include_source_changes=False)
        payload = {
            "ok": True,
            "updated_at": cat.updated_at,
            "catalog_path": str(model_stack.catalog_path()),
            "clis": {
                k: {
                    "ok": v.ok,
                    "version": v.version,
                    "unified": v.unified,
                    "model_count": len(v.models),
                    "default_model": v.default_model,
                    "error": v.error,
                }
                for k, v in cat.clis.items()
            },
            "diffs": diffs,
            "slots": [s.to_dict() for s in after],
        }
        drifts = _detect_model_drifts(stack_after)
        payload["drifts"] = drifts
        payload["drift_count"] = len(drifts)
        lines = [f"Refreshed model catalog at {model_stack.catalog_path()} ({cat.updated_at})"]
        for k, v in cat.clis.items():
            tag = "OK" if v.ok else "SKIP"
            info = f"{len(v.models)} models" if v.ok else (v.error or "unavailable")
            lines.append(f"  [{tag:<4}] {k:<14} {info}")
        if diffs:
            lines.append("Slot changes:")
            for d in diffs:
                lines.append(f"  - {d['slot']}: {d['old_model'] or '(native)'} -> {d['new_model'] or '(native)'}")
        else:
            lines.append("Slot changes: (none)")
        lines.extend(_format_drifts(drifts))
        _output(args, payload, "\n".join(lines))
        return EXIT_OK

    if action == "list":
        cli_filter = getattr(args, "cli", None)
        if getattr(args, "refresh", False):
            cat = model_stack.refresh_catalog(clis=[cli_filter] if cli_filter else None)
        else:
            cat = model_stack.load_catalog()
        models = model_stack.list_catalog_models(
            cat,
            cli=cli_filter,
            family=getattr(args, "family", None),
            filter_kw=getattr(args, "filter", None),
        )
        payload = {
            "catalog_present": cat is not None,
            "count": len(models),
            "models": [m.to_dict() for m in models],
        }
        human = (
            "(no cached catalog; run 'hflow models refresh' or pass --refresh)"
            if cat is None
            else model_stack.format_catalog_table(models)
        )
        _output(args, payload, human)
        return EXIT_OK

    if action == "pin":
        try:
            res = model_stack.pin_slot(args.slot, args.model_id, force=bool(args.force))
        except ValueError as exc:
            raise ValueError(f"无法将槽位 {args.slot} 固定到 {args.model_id}，{exc}") from exc
        human = f"Pinned {res['slot']} ({res['cli']}) -> {res['model_id']}"
        if res.get("warning"):
            human += f"\nWarning: {res['warning']}"
        _output(args, res, human)
        return EXIT_OK

    if action == "unpin":
        res = model_stack.unpin_slot(args.slot)
        human = f"Slot {res['slot']} was not pinned"
        if res["was_pinned"]:
            human = f"Unpinned {res['slot']}"
            if res["removed"] is not None:
                human += f" (was {res['removed']})"
        _output(args, res, human)
        return EXIT_OK

    if action == "stats":
        if not math.isfinite(args.days) or args.days < 0:
            raise ValueError("--days 必须为非负有限数")
        group_by = _normalize_stats_group_by(args.by)
        if group_by == "slot_model":
            stats = _load_slot_model_telemetry(days=args.days)
        else:
            stats = _load_optional_telemetry(days=args.days, group_by=args.by)
        payload = {
            "days": args.days,
            "group_by": group_by if group_by == "slot_model" else args.by,
            "stats": {k: v.to_dict() for k, v in stats.items()},
        }
        _output(args, payload, model_stack.format_stats_table(stats, group_by=group_by))
        return EXIT_OK

    if action == "doctor":
        stack = model_stack.ModelStack()
        telemetry = {
            **_load_optional_telemetry(group_by="runner"),
            **_load_optional_telemetry(group_by="model"),
        }
        diag = model_stack.diagnose_stack(
            stack,
            telemetry=telemetry,
            refresh=not bool(args.no_refresh),
        )
        if "drifts" not in diag:
            diag["drifts"] = _detect_model_drifts(stack)
        _output(args, diag, _format_models_doctor(diag))
        return EXIT_OK

    if action == "diff":
        stack, stale = _models_reader()
        cli_filter = getattr(args, "cli", None) or getattr(args, "show_cli", None)
        drifts = _detect_model_drifts(stack, cli=cli_filter)
        unregistered = model_stack.discover_unregistered_models(
            stack,
            cli=(cli_filter or "").strip() or None,
        )
        payload = {
            "ok": True,
            "cli": cli_filter or "",
            "count": len(drifts),
            "drifts": drifts,
            "hints": _drift_hints(drifts),
            "stale_auto_refresh": _models_stale_auto_refresh_enabled(),
            "stale_clis": stale,
            "unregistered_count": len(unregistered),
        }
        human_lines = ["=== hflow models diff ==="]
        if cli_filter:
            human_lines.append(f"CLI filter: {cli_filter}")
        note = _format_stale_catalog_note(stale)
        if note:
            human_lines.append(note)
        human_lines.extend(_format_drifts(drifts))
        if unregistered:
            human_lines.append(
                f"发现 {len(unregistered)} 个未注册新模型，运行 hflow models register --discover 查看并一键注册。"
            )
        _output(args, payload, "\n".join(human_lines))
        return EXIT_OK

    if action == "register":
        target_arg = getattr(args, "target", None)
        model_arg = getattr(args, "model_id", None)
        do_refresh = bool(getattr(args, "refresh", False) or getattr(args, "show_refresh", False))
        discover_flag = bool(getattr(args, "discover", False))
        has_positionals = target_arg is not None or model_arg is not None
        discover_mode = discover_flag or not has_positionals
        _validate_register_mode_flags(
            args,
            discover_flag=discover_flag,
            has_positionals=has_positionals,
            discover_mode=discover_mode,
        )
        if discover_mode:
            raw_cli = _register_cli_filter_raw(args)
            if raw_cli is not None and not str(raw_cli).strip():
                raise ValueError("--cli 不能为空字符串")
            cli_filter = str(raw_cli).strip() if raw_cli is not None else None
            if do_refresh:
                refresh_clis = [model_stack.canonical_cli_name(cli_filter)] if cli_filter else None
                cat = model_stack.refresh_catalog(clis=refresh_clis)
                stack = model_stack.ModelStack(
                    catalog=cat if isinstance(cat, model_stack.CatalogSnapshot) else None,
                )
            else:
                stack, _stale = _models_reader()
            items = model_stack.discover_unregistered_models(
                stack,
                cli=cli_filter,
                include_fast=bool(getattr(args, "include_fast", False)),
                include_disabled=bool(getattr(args, "include_disabled", False)),
            )
            payload = {
                "ok": True,
                "mode": "discover",
                "cli": cli_filter or "",
                "count": len(items),
                "models": items,
            }
            human = (
                _format_unregistered_models_table(
                    items,
                    catalog_present=bool(items) or stack.catalog(refresh=False) is not None,
                )
                if not args.json
                else None
            )
            _output(args, payload, human)
            return EXIT_OK

        cli_name, mid = _parse_register_target(target_arg, model_arg)
        slot_arg = getattr(args, "slot", None)
        if slot_arg is not None and not str(slot_arg).strip():
            raise ValueError("--slot 不能为空字符串")
        raw_patterns = getattr(args, "include_pattern", None)
        include_patterns: list[str] | None = None
        if raw_patterns is not None:
            include_patterns = []
            for pat in raw_patterns:
                cleaned = str(pat).strip()
                if not cleaned:
                    raise ValueError("--include-pattern 不能为空字符串")
                include_patterns.append(cleaned)
        tier_arg = getattr(args, "tier", None) or getattr(args, "show_tier", None)
        reg_kwargs: dict[str, Any] = {
            "slot": slot_arg,
            "tier": tier_arg or None,
            "policy": getattr(args, "policy", "pin") or "pin",
            "add_to_tier": not bool(getattr(args, "no_tier", False)),
            "tier_position": "prepend" if getattr(args, "prepend", False) else "append",
            "extra_tiers": getattr(args, "extra_tier", None) or (),
            "include_patterns": include_patterns,
            "overwrite": bool(getattr(args, "overwrite", False)),
            "force": bool(getattr(args, "force", False)),
            "dry_run": bool(getattr(args, "dry_run", False)),
        }
        if do_refresh:
            refreshed_cat = model_stack.refresh_catalog(
                clis=[model_stack.canonical_cli_name(cli_name)],
            )
            if isinstance(refreshed_cat, model_stack.CatalogSnapshot):
                reg_kwargs["catalog"] = refreshed_cat
        try:
            res = model_stack.register_model_slot(cli_name, mid, **reg_kwargs)
        except ValueError as exc:
            raise ValueError(f"无法注册模型 {cli_name}:{mid}，{exc}") from exc
        _output(args, res, _format_register_result(res))
        return EXIT_OK

    raise ValueError(f"未知 models 子命令: {action}")


def _format_rule_report(report: repo_rules.RuleEvaluationReport) -> str:
    lines = [f"RULES [{report.status}] {report.stage} {report.summary}".rstrip()]
    for item in report.results:
        lines.append(f"  [{item.status}] {item.pack_id}: {item.summary}".rstrip())
        lines.extend(f"    - {text}" for text in (*item.defects, *item.warnings))
    return "\n".join(lines)


def cmd_rules(args: argparse.Namespace) -> int:
    action = args.rules_action
    if action == "list":
        packs = repo_rules.load_rule_packs(include_disabled=True)
        _output(args, {"rules_dir": str(repo_rules.rules_dir()), "packs": [p.to_dict() for p in packs]},
                "\n".join(f"{p.pack_id} [{'enabled' if p.enabled else 'disabled'}] {p.title}" for p in packs)
                or f"(no rule packs in {repo_rules.rules_dir()})")
        return EXIT_OK
    if action == "match":
        identity, packs = repo_rules.match_rule_packs(_viz_repo(args.repo))
        _output(args, {"repo": identity.to_dict(), "matched_packs": [p.pack_id for p in packs]},
                f"{identity.canonical_root}: " + (", ".join(p.pack_id for p in packs) or "(no matching rule packs)"))
        return EXIT_OK
    if action == "show":
        pack = next((p for p in repo_rules.load_rule_packs(include_disabled=True) if p.pack_id == args.pack_id), None)
        if pack is None:
            raise ValueError(f"找不到规则包 {args.pack_id!r}")
        _output(args, pack.to_dict(), json.dumps(pack.to_dict(), ensure_ascii=False, indent=2))
        return EXIT_OK
    if action == "check":
        report = repo_rules.evaluate_repo_rules(
            _viz_repo(args.repo), stage=args.stage, work_dir=args.work_dir, target_sha=args.target_sha,
            base_sha=args.base_sha, apply=not args.plan_only, produce=args.produce,
        )
        _output(args, report.to_dict(), _format_rule_report(report))
        return EXIT_FAILED if report.blocked or not report.passed else EXIT_OK
    if action == "init":
        repo = str(Path(args.repo).expanduser().resolve()) if args.repo else None
        result = repo_rules.init_rule_pack(args.pack_id, repo_path=repo, title=args.title, force=args.force)
        _output(args, result, f"Created rule pack {result['pack_id']} at {result['path']}")
        return EXIT_OK
    if action == "init-delivery":
        pack_id = str(args.pack_id or "").strip()
        repo = str(Path(args.repo).expanduser().resolve()) if args.repo else None
        if not pack_id:
            if repo is None:
                raise ValueError("请指定 pack_id 或 --repo")
            names = repo_rules.resolve_repo_identity(repo).repo_names
            pack_id = str(names[0]).strip() if names else ""
            if not pack_id:
                raise ValueError("无法从 --repo 推断 pack_id，请显式指定")
        result = repo_rules.init_delivery_rule(
            pack_id, repo_path=repo, target=args.target, autonomy=args.autonomy,
            target_branch=str(args.branch or ""), ship_mode=args.ship_mode,
            ship_steps=list(args.ship_cmd or []), ship_instructions=str(args.ship_instructions or ""),
            post_ship_verify=list(args.post_verify or []), rollback_command=str(args.rollback_cmd or ""),
            title=str(args.title or ""), force=bool(args.force),
        )
        _output(args, result, f"Delivery rule {result['pack_id']} at {result['path']}")
        return EXIT_OK
    raise ValueError(f"未知 rules 子命令: {action}")


def _set_model_effort(cli: str, model_id: str, effort: str) -> dict[str, Any]:
    with config_ui._EDIT_LOCK:
        path = config_ui._config_file(None)
        cfg = config_ui._read_config(path)
        key = model_id.strip().lower()
        for name, entry in cfg.get("executors", {}).items():
            if model_stack._normalize_cli_name(name) != cli or not isinstance(entry, dict):
                continue
            models = entry.get("custom_models", [])
            for index, item in enumerate(models):
                if config_ui._model_key(item) == key:
                    models[index] = {**(item if isinstance(item, dict) else {"model_id": item}), "effort": effort}
        model_stack._atomic_write_json(path, cfg)
    return config_ui.get_config_state()


def _format_config_state(state: dict[str, Any]) -> str:
    lines = [f"Config: {state['config_path']}", "[Executors]"]
    for ex in state["executors"]:
        flags = ("enabled" if ex.get("enabled") else "disabled") + ("" if ex.get("installed") else ", not installed")
        lines.append(f"  {ex['id']:<14} {ex.get('bin', '')} ({flags}) models={len(ex.get('models') or [])}")
    lines.append("[Slots]")
    for slot in state["slots"]:
        resolved = (slot.get("resolved") or {}).get("model_id") or "(native)"
        lines.append(f"  {slot['slot']:<14} {slot.get('cli', '')} tier={slot.get('tier', '')} "
                     f"mode={slot['mode']} policy={slot.get('policy') or slot['mode']} -> {resolved}")
    lines.append(f"[Repo rules] {', '.join(p['pack_id'] for p in state['repo_rules']) or '(none)'}")
    ui = state.get("ui_verify") or {}
    reviewer = ui.get("reviewer") or "-"
    lines.append(
        f"[UI verify] mode={ui.get('mode', 'auto')} reviewer={reviewer} "
        f"review={ui.get('review_mode', 'auto')} max={ui.get('max_duration_secs', 20)}s "
        f"block_on={ui.get('block_on', 'p0')}"
    )
    wv = state.get("worker_view") or {}
    view_line = f"[Worker view] default_view={wv.get('default_view', 'hidden')}"
    if wv.get("env_override"):
        view_line += f" (env override: {wv['env_override']})"
    lines.append(view_line)
    profile_state = state.get("execution_profile")
    if not isinstance(profile_state, dict):
        profile_state = execution_profile_config()
    profile_line = (
        f"[Execution profile] profile={profile_state.get('profile', 'balanced')} "
        f"local_max_concurrent={profile_state.get('local_max_concurrent', 32)} "
        f"race_candidates={profile_state.get('race_candidates', 5)} "
        f"speculative_repair={str(bool(profile_state.get('speculative_repair', True))).lower()} "
        f"speculative_repair_mode={profile_state.get('speculative_repair_mode', DEFAULT_SPECULATIVE_REPAIR_MODE)} "
        f"speculative_repair_min_score={profile_state.get('speculative_repair_min_score', DEFAULT_SPECULATIVE_REPAIR_MIN_SCORE)} "
        f"min_race_quality_score={profile_state.get('min_race_quality_score', DEFAULT_MIN_RACE_QUALITY_SCORE)} "
        f"min_quality_reliability={profile_state.get('min_quality_reliability', DEFAULT_MIN_QUALITY_RELIABILITY)} "
        f"parallel_qa={str(bool(profile_state.get('parallel_qa', True))).lower()} "
        f"local_only={str(bool(profile_state.get('local_only', True))).lower()} "
        f"allow_fast_models={str(bool(profile_state.get('allow_fast_models', False))).lower()}"
    )
    if profile_state.get("env_override"):
        profile_line += f" (env override: {profile_state['env_override']})"
    lines.append(profile_line)
    delivery_state = state.get("delivery") or {}
    lines.append(
        f"[Delivery] autonomy={delivery_state.get('autonomy', 'manual')} "
        f"default_target={delivery_state.get('default_target', 'pr_auto_merge')} "
        f"judge_slot={delivery_state.get('judge_slot', 'high')} "
        f"dual_high_risk={delivery_state.get('dual_for_high_risk', True)} "
        f"min_confidence={delivery_state.get('min_confidence', 0.8)} "
        f"inbox={delivery_state.get('notify_inbox', True)} "
        f"judge_timeout={delivery_state.get('judge_timeout_secs', DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS)}s"
    )
    pool = state.get("compute_pool") or {}
    hosts = ",".join(pool.get("hosts") or []) or "-"
    lines.append(
        f"[Compute pool] enabled={str(bool(pool.get('enabled', False))).lower()} "
        f"mode={pool.get('mode', 'off')} hosts={hosts} "
        f"ui_host={pool.get('ui_host') or 'auto'} verify_host={pool.get('verify_host') or '-'} "
        f"shard_verify={str(bool(pool.get('shard_verify', True))).lower()} "
        f"cache={str(bool(pool.get('verify_cache_enabled', True))).lower()} "
        f"fallback_local={str(bool(pool.get('fallback_local', True))).lower()}"
    )
    sound_state = state.get("sound")
    if not isinstance(sound_state, dict):
        sound_state = sound_config()
    lines.append(
        f"[Sound] enabled={str(bool(sound_state.get('enabled', True))).lower()} "
        f"sound={sound_state.get('sound', 'cow-mooing')} "
        f"custom_file={sound_state.get('custom_file') or '-'} "
        f"on_failure={str(bool(sound_state.get('on_failure', False))).lower()} "
        f"triggers={','.join(sound_state.get('triggers') or []) or 'none'}"
    )
    return "\n".join(lines)


def cmd_config(args: argparse.Namespace) -> int:
    action = args.config_action or "ui"
    if action == "ui":
        if not 0 <= args.port <= 65535 or args.idle_timeout < 0:
            raise ValueError("--port 必须在 0–65535 之间，--idle-timeout 必须为非负整数")
        return config_ui.serve_config_ui(
            port=args.port, open_browser=not args.no_open, idle_timeout_secs=args.idle_timeout,
        )
    if action == "show":
        state = config_ui.get_config_state(refresh_catalog=args.refresh)
        _output(args, state, _format_config_state(state))
        return EXIT_OK
    options: dict[str, Any]
    if action == "set-executor":
        mutation = "upsert_executor"
        options = {"bin": args.bin, "label": args.label, "default_family": args.family,
                   "model_flag": args.model_flag, "enabled": args.enabled}
        payload = {"cli": args.cli}
    elif action == "add-model":
        mutation = "add_model"
        options = {"display_name": args.name, "family": args.family}
        payload = {"cli": args.cli, "model_id": args.model_id}
    elif action == "remove-model":
        mutation, options = "remove_model", {}
        payload = {"cli": args.cli, "model_id": args.model_id}
    elif action == "set-slot":
        mutation = "upsert_slot"
        options = {"cli": args.cli, "tier": args.tier, "mode": args.mode,
                   "model_id": args.model, "fallback_model": args.fallback}
        if getattr(args, "lineage", None) is not None:
            options["lineage"] = args.lineage
        if getattr(args, "allow_provider", None) is not None:
            options["allow_providers"] = list(args.allow_provider)
        if getattr(args, "deny_provider", None) is not None:
            options["deny_providers"] = list(args.deny_provider)
        if bool(getattr(args, "clear_include_patterns", False)):
            if getattr(args, "include_pattern", None):
                raise ValueError("--clear-include-patterns 不能与 --include-pattern 同时使用")
            options["clear_include_patterns"] = True
        elif getattr(args, "include_pattern", None) is not None:
            options["include_patterns"] = list(args.include_pattern)
        payload = {"slot": args.slot}
    elif action == "delete-slot":
        mutation, options, payload = "delete_slot", {}, {"slot": args.slot}
    elif action == "restore-slot":
        mutation, options, payload = "restore_slot", {}, {"slot": args.slot}
    elif action == "set-ui-verify":
        provided = {
            key: value for key, value in {
                "mode": args.mode,
                "reviewer": args.reviewer,
                "review_mode": args.review_mode,
                "max_duration_secs": args.max_duration,
                "block_on": args.block_on,
                "dual_review": args.dual_review,
                "cleanup_raw_capture": args.cleanup_raw_capture,
            }.items() if value is not None
        }
        if args.reset and provided:
            raise ValueError("--reset 不能与其它 ui-verify 选项同时使用")
        if args.reset:
            reply = config_ui.apply_config_mutation("reset_ui_verify", {})
            _output(args, reply, "Saved reset_ui_verify")
            return EXIT_OK
        if not provided:
            raise ValueError(
                "请指定 --mode、--reviewer、--review-mode、--max-duration、--block-on、"
                "--dual-review、--cleanup-raw-capture 或 --reset"
            )
        reply = config_ui.apply_config_mutation("set_ui_verify", provided)
        _output(args, reply, "Saved set_ui_verify")
        return EXIT_OK
    elif action == "set-view":
        if args.reset and args.view:
            raise ValueError("--reset 不能与视图模式同时使用")
        if args.reset:
            reply = config_ui.apply_config_mutation("reset_worker_view", {})
            _output(args, reply, "Saved reset_worker_view")
            return EXIT_OK
        if not args.view:
            raise ValueError("请指定视图模式 hidden、split、tabs，或使用 --reset")
        reply = config_ui.apply_config_mutation("set_worker_view", {"default_view": args.view})
        _output(args, reply, "Saved set_worker_view")
        return EXIT_OK
    elif action == "set-profile":
        provided = {
            key: value for key, value in {
                "profile": args.profile,
                "local_max_concurrent": args.local_max_concurrent,
                "race_candidates": args.race_candidates,
                "speculative_repair": args.speculative_repair,
                "speculative_repair_mode": args.speculative_repair_mode,
                "speculative_repair_min_score": args.speculative_repair_min_score,
                "min_race_quality_score": args.min_race_quality_score,
                "min_quality_reliability": args.min_quality_reliability,
                "parallel_qa": args.parallel_qa,
            }.items() if value is not None
        }
        if args.reset and provided:
            raise ValueError("--reset 不能与其它 profile 选项同时使用")
        if args.reset:
            reply = config_ui.apply_config_mutation("reset_execution_profile", {})
            _output(args, reply, "Saved reset_execution_profile")
            return EXIT_OK
        if not provided:
            raise ValueError(
                "请指定 profile（balanced|turbo）、--local-max-concurrent、--race-candidates、"
                "--speculative-repair、--speculative-repair-mode、--speculative-repair-min-score、"
                "--min-race-quality-score、--min-quality-reliability、--parallel-qa 或 --reset"
            )
        reply = config_ui.apply_config_mutation("set_execution_profile", provided)
        _output(args, reply, "Saved set_execution_profile")
        return EXIT_OK
    elif action == "set-delivery":
        provided = {
            key: value for key, value in {
                "autonomy": args.autonomy,
                "default_target": args.default_target,
                "judge_slot": args.judge_slot,
                "min_confidence": args.min_confidence,
                "max_fix_rounds": args.max_fix_rounds,
                "ci_timeout_secs": args.ci_timeout,
                "judge_timeout_secs": args.judge_timeout,
                "dual_for_high_risk": args.dual_for_high_risk,
                "notify_inbox": args.notify_inbox,
                "notify_on_delivered": args.notify_on_delivered,
            }.items() if value is not None
        }
        if args.reset and provided:
            raise ValueError("--reset 不能与其它 delivery 选项同时使用")
        if args.reset:
            reply = config_ui.apply_config_mutation("reset_delivery", {})
            _output(args, reply, "Saved reset_delivery")
            return EXIT_OK
        if not provided:
            raise ValueError(
                "请指定 --autonomy、--default-target、--judge-slot、--min-confidence、"
                "--max-fix-rounds、--ci-timeout、--judge-timeout、--dual-high-risk、--inbox、--notify-delivered 或 --reset"
            )
        _validate_judge_timeout(args.judge_timeout)
        reply = config_ui.apply_config_mutation("set_delivery", provided)
        _output(args, reply, "Saved set_delivery")
        return EXIT_OK
    elif action == "set-compute":
        reply = _save_compute_settings(_compute_settings_payload(args))
        _output(args, reply, "Saved set_compute_pool")
        return EXIT_OK
    elif action == "set-research":
        provided = {
            field: getattr(args, field) for field in (
                "default_dir", "inject_context", "max_context_topics", "max_context_chars",
                "auto_index_on_closeout", "privacy_check",
            ) if getattr(args, field) is not None
        }
        if args.reset and provided:
            raise ValueError("--reset 不能与其它研究选项同时使用")
        if not args.reset and not provided:
            raise ValueError("请指定要修改的研究选项或 --reset")
        for field in ("inject_context", "auto_index_on_closeout"):
            if field in provided:
                provided[field] = provided[field] == "true"
        mutation = "reset_research" if args.reset else "set_research"
        _output(args, config_ui.apply_config_mutation(mutation, provided), f"Saved {mutation}")
        return EXIT_OK
    elif action == "set-sre":
        return _cmd_config_set_sre(args)
    elif action == "set-sound":
        provided = {
            key: value for key, value in {
                "enabled": args.enabled,
                "sound": args.sound,
                "custom_file": args.custom_file,
                "on_failure": args.on_failure,
            }.items() if value is not None
        }
        if args.triggers is not None:
            provided["triggers"] = _parse_cli_sound_triggers(args.triggers)
        if args.reset and (provided or args.test):
            raise ValueError("--reset 不能与其它 sound 选项或 --test 同时使用")
        if args.reset:
            reply = config_ui.apply_config_mutation("reset_sound", {})
            _output(args, reply, "Saved reset_sound")
            return EXIT_OK
        if not provided and not args.test:
            raise ValueError(
                "请指定 --enable、--disable、--sound、--file、--triggers、--on-failure、--no-on-failure、--test 或 --reset"
            )
        reply: dict[str, Any] | None = None
        if provided:
            reply = config_ui.apply_config_mutation("set_sound", provided)
        if args.test:
            test_kwargs: dict[str, Any] = {}
            if args.sound is not None:
                test_kwargs["sound_name"] = args.sound
            if args.custom_file is not None:
                test_kwargs["custom_file"] = args.custom_file
            sound_result = notify_sound.play_sound_test(**test_kwargs)
            if not isinstance(sound_result, dict):
                sound_result = {}
            played = bool(sound_result.get("played"))
            if reply is not None:
                out_payload: dict[str, Any] = {**reply, "sound_result": sound_result}
                human = (
                    f"Saved set_sound (test played={str(played).lower()} "
                    f"sound={sound_result.get('sound') or '-'} "
                    f"player={sound_result.get('player') or '-'} "
                    f"reason={sound_result.get('reason') or '-'})"
                )
            else:
                out_payload = {
                    "ok": played,
                    "action": "test_sound",
                    "sound_result": sound_result,
                }
                human = (
                    f"sound test played={str(played).lower()} "
                    f"sound={sound_result.get('sound') or '-'} "
                    f"player={sound_result.get('player') or '-'} "
                    f"reason={sound_result.get('reason') or '-'}"
                )
            _output(args, out_payload, human)
            return EXIT_OK if (reply is not None or played) else EXIT_FAILED
        _output(args, reply, "Saved set_sound")
        return EXIT_OK
    else:
        raise ValueError(f"未知 config 子命令: {action}")
    payload.update((key, value) for key, value in options.items() if value is not None)
    reply = config_ui.apply_config_mutation(mutation, payload)
    if action == "add-model" and args.effort:
        effort = args.effort.strip().lower()
        if not re.fullmatch(r"[a-z0-9_-]{1,32}", effort):
            raise ValueError(f"无效的 --effort: {args.effort!r}")
        reply["state"] = _set_model_effort(
            model_stack._normalize_cli_name(args.cli.strip().lower()), args.model_id, effort,
        )
    target = " ".join(str(payload[key]) for key in ("slot", "cli", "model_id") if key in payload)
    _output(args, reply, f"Saved {mutation}: {target}")
    return EXIT_OK


def cmd_selftest(args: argparse.Namespace) -> int:
    smoke_model = str(getattr(args, "model", "") or "").strip() or None
    sandbox = str(getattr(args, "sandbox", "shadow") or "shadow").strip().lower() or "shadow"
    kwargs: dict[str, Any] = {
        "tier": args.tier,
        "repo_tests": bool(args.repo_tests),
        "require_clis": tuple(args.require_cli or ()),
        "live_smoke": bool(args.live_smoke),
        "smoke_runner": str(args.smoke_runner or ""),
        "smoke_model": smoke_model,
        "record_incidents": not bool(args.no_record),
    }
    if _signature_accepts(selftest.run_selftest, "sandbox_mode"):
        kwargs["sandbox_mode"] = sandbox
    elif _signature_accepts(selftest.run_selftest, "sandbox"):
        kwargs["sandbox"] = sandbox

    original_l2 = selftest.run_l2_probes

    def _run_l2_with_sandbox(*call_args: Any, **call_kwargs: Any) -> Any:
        if _signature_accepts(original_l2, "sandbox_mode"):
            call_kwargs.setdefault("sandbox_mode", sandbox)
        elif _signature_accepts(original_l2, "sandbox"):
            call_kwargs.setdefault("sandbox", sandbox)
        return original_l2(*call_args, **call_kwargs)

    selftest.run_l2_probes = _run_l2_with_sandbox
    try:
        report = _call_with_signature(selftest.run_selftest, **kwargs)
    finally:
        selftest.run_l2_probes = original_l2
    _output(args, report.to_dict(), selftest.format_selftest_report(report))
    return selftest.exit_code_for_report(report)


def cmd_retro(args: argparse.Namespace) -> int:
    if args.review and args.fix:
        raise ValueError("不可同时指定 --review 与 --fix")
    if args.apply and not args.fix:
        raise ValueError("--apply 必须配合 --fix 使用")
    ledger = Ledger()
    report = retro.collect_retro_report(
        ledger, days=args.days, limit=args.limit, run_id=args.run, repo_path=args.repo,
        formation=args.formation, include_live=not args.no_live,
    )
    bundle = retro.save_retro_bundle(ledger, report, out_path=args.out)
    if not (args.review or args.fix):
        saved = bundle.get("retro_dir") or bundle.get("report_md") or bundle.get("markdown") or next(iter(bundle.values()), "")
        human = None if args.json else f"{retro.render_retro_terminal(report)}\n\n复盘包已保存：{saved}"
        if human is not None:
            hint = _evolve_call(evolve_loop.format_pending_hint, ledger, default="")
            if hint:
                human = f"{human}\n{hint}"
        _output(args, {"ok": True, "report": report, "bundle": bundle}, human)
        return EXIT_OK
    source_repo = retro.resolve_hflow_source_repo(args.hflow_repo)
    if args.hflow_repo and source_repo is None:
        raise ValueError(f"指定的 --hflow-repo 无效（未找到 src/hflow/cli.py 与 scripts/check.py）：{args.hflow_repo}")
    result = retro.run_retro_agent(
        ledger, report, bundle, mode="fix" if args.fix else "review", runner=args.runner,
        source_repo=source_repo, apply_fix=args.apply, dry_run=args.dry_run,
    )
    _output(args, result, json.dumps(result, ensure_ascii=False, indent=2, default=str))
    return EXIT_OK if result.get("ok") else EXIT_FAILED


def _format_evolve_action_human(res: Any, verb: str, proposal_id: str) -> str:
    if not isinstance(res, dict):
        return json.dumps(res, ensure_ascii=False, indent=2, default=str)
    if res.get("summary") or res.get("message"):
        return str(res.get("summary") or res.get("message"))
    if res.get("plan"):
        return f"Preview only ({verb} {proposal_id}): no changes applied"
    if not res.get("ok"):
        return f"Failed to {verb} proposal {proposal_id}: {res.get('error') or 'unknown_error'}"
    if res.get("manual_required"):
        cmd = str(res.get("command") or "").strip()
        return (
            f"Manual command required for {proposal_id} (not executed): {cmd}"
            if cmd
            else f"Manual action required for {proposal_id} (not executed)"
        )
    past = {"apply": "Approved", "dismiss": "Dismissed", "snooze": "Snoozed", "undo": "Undid"}.get(verb, verb.title())
    return f"{past} proposal {proposal_id}"


def cmd_evolve(args: argparse.Namespace) -> int:
    action = args.evolve_action
    ledger = Ledger()

    if action == "status":
        incidents = ledger.list_incidents(status=None if args.all else "open", limit=200)
        checks, recs = selftest.run_l3_audit(ledger)
        extras = _evolve_proposal_bundle(ledger, include_all=bool(args.all))
        payload = {
            "open_count": sum(1 for i in incidents if i.get("status") == "open"),
            "total_listed": len(incidents),
            "incidents": incidents,
            "checks": [c.to_dict() for c in checks],
            "recommendations": recs,
            "proposals": extras["proposals"],
            "lessons": extras["lessons"],
            "reviews_summary": extras["reviews_summary"],
        }
        if not incidents:
            human = "(no incidents recorded)" if args.all else "(no open incidents)"
        else:
            lines = [f"Incidents ({len(incidents)} listed):"]
            for inc in incidents:
                excerpt = str(inc.get("excerpt_redacted") or "").replace("\n", " ")[:90]
                target = inc.get("runner_id") or inc.get("binary") or "-"
                lines.append(
                    f"  {inc['incident_id']} [{inc['status']}] x{inc['count']} "
                    f"{inc['category']} ({target}) — {excerpt}"
                )
            human = "\n".join(lines)
        proposal_human = _render_proposals_human(extras)
        if proposal_human:
            human = f"{proposal_human}\n\n{human}"
        _output(args, payload, human)
        return EXIT_OK

    if action == "recommend":
        proposal_id = str(getattr(args, "proposal_id", "") or "").strip()
        if proposal_id:
            detail = evolve_loop.inspect_proposal(ledger, proposal_id)
            _output(args, detail, _render_proposal_detail_human(detail))
            return _evolve_result_exit(detail)
        checks, recs = selftest.run_l3_audit(ledger)
        extras = _evolve_proposal_bundle(ledger, include_all=False)
        payload = {
            "recommendations": recs,
            "checks": [c.to_dict() for c in checks],
            "proposals": extras["proposals"],
        }
        if not recs:
            human = "(no evolution recommendations)"
        else:
            lines = [f"Evolution recommendations ({len(recs)}):"]
            for idx, rec in enumerate(recs, 1):
                lines.append(f"  {idx}. [{rec.get('priority', 'medium').upper()}] {rec.get('summary')}")
                if rec.get("action"):
                    lines.append(f"     action: {rec['action']}")
                if rec.get("command"):
                    lines.append(f"     run:    {rec['command']}")
            human = "\n".join(lines)
        proposal_human = _render_proposals_human(extras)
        if proposal_human:
            human = f"{human}\n\n{proposal_human}"
        _output(args, payload, human)
        return EXIT_OK

    if action == "export-fixture":
        out_dir = Path(args.out).expanduser() if args.out else Path("tests/fixtures/incidents")
        dest = selftest.export_incident_fixture(ledger, args.incident_id, out_dir)
        payload = {
            "ok": True,
            "incident_id": args.incident_id,
            "fixture_path": str(dest),
        }
        _output(args, payload, f"Exported redacted incident fixture: {dest}")
        return EXIT_OK

    if action == "apply":
        proposal_id = str(getattr(args, "proposal_id", "") or "").strip()
        if proposal_id:
            res = evolve_loop.approve_proposal(
                ledger,
                proposal_id,
                plan=_evolve_wants_plan(args),
                out_dir=str(getattr(args, "out", "") or ""),
            )
            _output(args, res, _format_evolve_action_human(res, "apply", proposal_id))
            return _evolve_result_exit(res)
        if _evolve_wants_plan(args):
            res = {
                "ok": True,
                "plan": True,
                "mode": "local_self_heal",
                "mutated": False,
                "would_refresh_catalog": True,
                "would_reprobe_l2": True,
            }
            _output(args, res, "evolve apply --plan: preview local self-heal; no changes applied")
            return EXIT_OK
        res = selftest.apply_local_evolution(ledger)
        human = (
            f"evolve apply: ok={res['ok']} catalog_refreshed={res['catalog_refreshed']} "
            f"resolved_incidents={res['resolved_incidents']} "
            f"cleared_runners={len(res['cleared_runners'])}"
        )
        _output(args, res, human)
        return EXIT_OK if res.get("ok") else EXIT_FAILED

    if action == "dismiss":
        target_id = str(args.incident_id or "")
        if target_id.startswith("prp-"):
            res = evolve_loop.dismiss_proposal(
                ledger,
                target_id,
                reason=str(getattr(args, "reason", "") or ""),
                plan=_evolve_wants_plan(args),
            )
            _output(args, res, _format_evolve_action_human(res, "dismiss", target_id))
            return _evolve_result_exit(res)
        inc = ledger.get_incident(args.incident_id)
        if inc is None:
            raise ValueError(f"Unknown incident ID: {args.incident_id}")
        if _evolve_wants_plan(args):
            payload = {
                "ok": True,
                "plan": True,
                "incident_id": args.incident_id,
                "would_set_status": "ignored",
                "mutated": False,
            }
            _output(args, payload, f"evolve dismiss --plan: would mark incident {args.incident_id} as ignored")
            return EXIT_OK
        ledger.update_incident_status(args.incident_id, "ignored")
        payload = {"ok": True, "incident_id": args.incident_id, "status": "ignored"}
        _output(args, payload, f"Dismissed incident {args.incident_id} (status=ignored)")
        return EXIT_OK

    if action == "snooze":
        proposal_id = str(args.proposal_id)
        raw_days = getattr(args, "days", 7)
        snooze_days = 7 if raw_days is None else int(raw_days)
        res = evolve_loop.snooze_proposal(
            ledger,
            proposal_id,
            days=snooze_days,
            reason=str(getattr(args, "reason", "") or ""),
            plan=_evolve_wants_plan(args),
        )
        _output(args, res, _format_evolve_action_human(res, "snooze", proposal_id))
        return _evolve_result_exit(res)

    if action == "undo":
        proposal_id = str(args.proposal_id)
        res = evolve_loop.undo_proposal(
            ledger,
            proposal_id,
            plan=_evolve_wants_plan(args),
        )
        _output(args, res, _format_evolve_action_human(res, "undo", proposal_id))
        return _evolve_result_exit(res)

    if action == "review":
        res = evolve_loop.run_explicit_review(
            ledger,
            run_id=str(getattr(args, "run", "") or ""),
            repo_path=str(getattr(args, "repo", "") or ""),
            use_llm=bool(getattr(args, "llm", False)),
            runner=str(getattr(args, "runner", "") or "auto"),
            plan=_evolve_wants_plan(args),
        )
        human = json.dumps(res, ensure_ascii=False, indent=2, default=str)
        _output(args, res, human)
        return _evolve_result_exit(res)

    raise ValueError(f"未知 evolve 子命令: {action}")


def cmd_version(args: argparse.Namespace) -> int:
    _output(args, {"version": HFLOW_VERSION}, f"hflow {HFLOW_VERSION}")
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    top_level_cli = argv is None
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    identity = WorkerIdentity.from_env()
    if raw_argv[:1] == [worktree_gc.WATCHDOG_INTERNAL_FLAG]:
        if identity.is_worker:
            print(
                "错误：HFLOW_WORKER=1 严禁执行控制面命令 "
                f"`{worktree_gc.WATCHDOG_INTERNAL_FLAG}`（仅外层主控允许调度和收尾）。",
                file=sys.stderr,
            )
            return EXIT_FORBIDDEN
        watchdog = argparse.ArgumentParser(prog="hflow __hflow_watchdog", allow_abbrev=False)
        watchdog.add_argument("--pipe-fd", required=True, type=int)
        watchdog.add_argument("--run-id", required=True)
        watchdog.add_argument("--ledger-db", required=True)
        watchdog.add_argument("--run-dir", required=True)
        watchdog.add_argument("--caller-tid", default="")
        try:
            args = watchdog.parse_args(raw_argv[1:])
        except SystemExit as exc:
            return int(exc.code)
        return worktree_gc.run_watchdog_loop(
            pipe_fd=args.pipe_fd, run_id=args.run_id, ledger_db=args.ledger_db,
            run_dir=args.run_dir, caller_tid=args.caller_tid,
        )
    argv = raw_argv
    # Recognize forbidden commands even when their arguments are missing or invalid.
    if identity.is_worker:
        command = _command_tokens(argv)
        if command:
            name, *tail = command
            action = _extract_subcommand_action(name, tail)
            if name in CONTROL_PLANE_COMMANDS or (name, action) in WORKER_BLOCKED_SUBCOMMANDS:
                _, message = check_worker_guard(name, argparse.Namespace(action=action), identity)
                print(f"错误：{message}", file=sys.stderr)
                return EXIT_FORBIDDEN
    try:
        args = build_parser().parse_args(argv)
    except SystemExit as exc:
        return int(exc.code)
    allowed, message = check_worker_guard(args.cmd, args, identity)
    if not allowed:
        print(f"错误：{message}", file=sys.stderr)
        return EXIT_FORBIDDEN

    original_cwd = None
    try:
        global _RESOLVED_CLI_ENTRY
        if sys.argv and sys.argv[0] and sys.argv[0] != "-c":
            try:
                cand = Path(sys.argv[0]).expanduser()
                if cand.is_file():
                    _RESOLVED_CLI_ENTRY = str(cand.resolve())
            except OSError:
                pass
        if identity.is_worker:
            if not all((identity.run_id, identity.task_id, identity.attempt_id, identity.actor)):
                raise WorkerForbidden("缺少 Worker 所属的 run、task、attempt 或 actor")
            if getattr(args, "run", None) not in (None, identity.run_id):
                raise WorkerForbidden("Worker 只能访问环境绑定的 run")
            args.run = identity.run_id
        args.identity = identity
        v1_driver.setup_env()
        if args.cwd:
            work_dir = Path(args.cwd).expanduser().resolve()
            original_cwd = Path.cwd()
            os.chdir(work_dir)
        return args.func(args)
    except (WorkerForbidden, LedgerConflictError, ValueError, TypeError, OSError,
            LedgerError, sqlite3.Error, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"错误：{exc}", file=sys.stderr)
        if isinstance(exc, WorkerForbidden):
            return EXIT_FORBIDDEN
        if isinstance(exc, LedgerConflictError):
            return EXIT_CONFLICT
        return EXIT_INVALID_INPUT if isinstance(exc, (ValueError, TypeError, FileNotFoundError)) else EXIT_FAILED
    except KeyboardInterrupt:
        import signal
        try:
            sys.stdout.flush()
            sys.stderr.flush()
        except OSError:
            pass
        signum = getattr(signal, "SIGINT", None)
        code = 128 + int(signum) if signum is not None else 130
        if top_level_cli:
            import threading
            current = threading.current_thread()
            if any(thread is not current and thread.is_alive() and not thread.daemon
                   for thread in threading.enumerate()):
                if original_cwd is not None:
                    try:
                        os.chdir(original_cwd)
                    except OSError:
                        pass
                os._exit(code)
        return code
    finally:
        if original_cwd is not None:
            os.chdir(original_cwd)


if __name__ == "__main__":
    sys.exit(main())
