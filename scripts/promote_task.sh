#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"

exec python3 - "$ROOT" "$@" <<'PY'
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

root = Path(sys.argv[1])
args = sys.argv[2:]
dry_run = False
push = False
requested = None

for arg in args:
    if arg == "--dry-run":
        dry_run = True
    elif arg == "--push":
        push = True
    elif arg in {"-h", "--help"}:
        print("用法: scripts/promote_task.sh [--next|TASK_ID] [--dry-run] [--push]")
        print("  --next     按 BACKLOG 顺序选择首个未完成任务（默认）")
        print("  TASK_ID    人工显式选择一张 READY 任务卡")
        print("  --dry-run  只打印将写入的 CURRENT_TASK，不修改文件")
        print("  --push     提交并推送 MAINLINE.md 与 STALL_COUNT；默认只写本地")
        raise SystemExit(0)
    elif arg == "--next":
        requested = None
    elif arg.startswith("-"):
        raise SystemExit(f"未知参数: {arg}；使用 --help 查看用法")
    elif requested is None:
        requested = arg
    else:
        raise SystemExit("只能指定一个 TASK_ID")

backlog_path = root / "docs" / "BACKLOG.md"
mainline_path = root / "docs" / "MAINLINE.md"
completed_path = root / "COMPLETED"
stall_path = root / "STALL_COUNT"

backlog = backlog_path.read_text(encoding="utf-8")
mainline = mainline_path.read_text(encoding="utf-8")
completed = completed_path.read_text(encoding="utf-8") if completed_path.exists() else ""
done_ids = set(re.findall(r"^DONE:\s*(\S+)\s*$", completed, re.M))

if "## 有序任务队列" not in backlog:
    raise SystemExit("BACKLOG.md 缺少“## 有序任务队列”")
queue_text = backlog.split("## 有序任务队列", 1)[1]
queue_text = queue_text.split("\n## ", 1)[0]

pattern = re.compile(
    r"^###\s+(\d+)\.\s+[^\n]+\n(.*?)(?=^###\s+\d+\.|\Z)",
    re.M | re.S,
)
items = []
seen_ids = set()
for match in pattern.finditer(queue_text):
    number = int(match.group(1))
    body = match.group(2)
    fields = {}
    for line in body.splitlines():
        field = re.match(r"^([A-Z_]+|描述|依据|允许修改|验收命令|完成定义):\s*(.*)$", line)
        if field:
            fields[field.group(1)] = field.group(2).strip()
    task_id = fields.get("TASK_ID")
    if not task_id:
        raise SystemExit(f"队列第 {number} 项缺少 TASK_ID")
    if task_id in seen_ids:
        raise SystemExit(f"队列存在重复 TASK_ID: {task_id}")
    seen_ids.add(task_id)
    fields["_number"] = number
    items.append(fields)

if not items:
    raise SystemExit("BACKLOG.md 有序队列为空")

current_id_match = re.search(r"^TASK_ID:\s*(\S+)\s*$", mainline, re.M)
current_status_match = re.search(r"^STATUS:\s*(\S+)\s*$", mainline, re.M)
if not current_id_match or not current_status_match:
    raise SystemExit("MAINLINE.md 当前任务区缺少 TASK_ID 或 STATUS")
current_id = current_id_match.group(1)
current_status = current_status_match.group(1)

if current_id == "UNASSIGNED":
    if current_status != "WAITING_EXTERNAL_TASK":
        raise SystemExit(f"UNASSIGNED 的 STATUS 必须是 WAITING_EXTERNAL_TASK，实际为 {current_status}")
elif current_status != "READY" or current_id not in done_ids:
    raise SystemExit(
        f"当前任务 {current_id} 尚未完成（STATUS={current_status}）；不得覆盖 CURRENT_TASK"
    )

if requested:
    selected = next((item for item in items if item.get("TASK_ID") == requested), None)
    if selected is None:
        raise SystemExit(f"BACKLOG 队列中不存在 TASK_ID: {requested}")
    if selected["TASK_ID"] in done_ids:
        raise SystemExit(f"{requested} 已有 DONE 记录，不能重复晋级")
else:
    selected = next((item for item in items if item["TASK_ID"] not in done_ids), None)
    if selected is None:
        print("BACKLOG 中的任务均已 DONE；等待人工补充后续队列。")
        raise SystemExit(0)

task_id = selected["TASK_ID"]
queue_status = selected.get("QUEUE_STATUS", "")
if queue_status != "READY":
    reason = selected.get("BLOCKED_REASON") or selected.get("描述") or "未说明原因"
    raise SystemExit(
        f"队首未完成任务 {task_id} 的 QUEUE_STATUS={queue_status or '缺失'}，停止晋级：{reason}\n"
        "不得自动跳过队列项；请先由人或外部拆解器处理。"
    )

required = ["PHASE", "描述", "依据", "允许修改", "验收命令", "完成定义", "REFERENCE"]
missing = [key for key in required if not selected.get(key)]
if missing:
    raise SystemExit(f"{task_id} 缺少必填字段: {', '.join(missing)}")
for key in ["允许修改", "验收命令"]:
    if selected[key] in {"无", "待拆解", "待填写"} or selected[key].startswith("待"):
        raise SystemExit(f"{task_id} 的 {key} 尚不可执行，不能晋级")


def runtime_guard() -> None:
    stop = root / "AUTO_STOP"
    if stop.exists():
        raise SystemExit("存在 AUTO_STOP；必须先由人工排查并移除，不能晋级新任务")

    lock = Path("/tmp/fasti-auto.lock")
    if lock.exists():
        age = max(0, int(time.time() - lock.stat().st_mtime))
        if age < 40 * 60:
            raise SystemExit(f"存在 {age} 秒内的新鲜 /tmp/fasti-auto.lock；等待本轮结束后再晋级")

    if shutil.which("pgrep"):
        result = subprocess.run(["pgrep", "-x", "cargo"], capture_output=True)
        if result.returncode == 0:
            raise SystemExit("仍有 cargo 进程在运行；等待其结束后再晋级")


task_lines = [
    f"TASK_ID: {task_id}",
    "STATUS: READY",
    f"描述: {selected['描述']}",
    f"依据: {selected['依据']}",
    f"允许修改: {selected['允许修改']}",
    f"验收命令: {selected['验收命令']}",
    f"完成定义: {selected['完成定义']}",
    f"REFERENCE: {selected['REFERENCE']}",
    "BLOCKED_REASON:",
]
task_block = "\n".join(task_lines)
phase = selected["PHASE"]

if dry_run:
    print(f"将晋级第 {selected['_number']:02d} 项：{task_id}")
    print(f"当前阶段：{phase}")
    print(task_block)
    raise SystemExit(0)

runtime_guard()

updated, phase_replacements = re.subn(
    r"(## 当前阶段\n\n).*?(\n\n## 当前唯一任务)",
    lambda match: match.group(1) + phase + match.group(2),
    mainline,
    count=1,
    flags=re.S,
)
if phase_replacements != 1:
    raise SystemExit("无法定位 MAINLINE.md 的“当前阶段”区")

updated, task_replacements = re.subn(
    r"(## 当前唯一任务\n\n).*?(\n\n## 阶段出口 checklist)",
    lambda match: match.group(1) + task_block + match.group(2),
    updated,
    count=1,
    flags=re.S,
)
if task_replacements != 1:
    raise SystemExit("无法定位 MAINLINE.md 的“当前唯一任务”区")

mainline_path.write_text(updated, encoding="utf-8")
stall_path.write_text("0\n", encoding="utf-8")
print(f"已将 {task_id} 写入 CURRENT_TASK，STATUS=READY，STALL_COUNT=0")

if not push:
    print("未提交。检查无误后可提交 MAINLINE.md 与 STALL_COUNT，或使用 --push。")
    raise SystemExit(0)


def git(*git_args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *git_args],
        cwd=root,
        text=True,
        capture_output=True,
        check=False,
    )


diff_check = git("diff", "--check", "--", "docs/MAINLINE.md", "STALL_COUNT")
if diff_check.returncode != 0:
    sys.stderr.write(diff_check.stdout)
    sys.stderr.write(diff_check.stderr)
    raise SystemExit("git diff --check 失败，未提交")

add = git("add", "--", "docs/MAINLINE.md", "STALL_COUNT")
if add.returncode != 0:
    sys.stderr.write(add.stdout)
    sys.stderr.write(add.stderr)
    raise SystemExit("git add 失败")

cached = git("diff", "--cached", "--quiet", "--", "docs/MAINLINE.md")
if cached.returncode == 0:
    raise SystemExit("MAINLINE.md 没有实际变化，未创建空提交")
if cached.returncode != 1:
    sys.stderr.write(cached.stderr)
    raise SystemExit("无法检查暂存区差异")

commit = git(
    "-c",
    "user.name=lzhdy",
    "-c",
    "user.email=lzhdy@users.noreply.github.com",
    "commit",
    "-m",
    f"docs(auto): 晋升 {task_id} 到 CURRENT_TASK",
)
if commit.returncode != 0:
    sys.stderr.write(commit.stdout)
    sys.stderr.write(commit.stderr)
    raise SystemExit("提交失败；未推送")

pull = git("pull", "--ff-only")
if pull.returncode != 0:
    sys.stderr.write(pull.stdout)
    sys.stderr.write(pull.stderr)
    raise SystemExit("本地提交已创建，但 git pull --ff-only 失败；未推送")

push_result = git("push", "origin", "master")
if push_result.returncode != 0:
    sys.stderr.write(push_result.stdout)
    sys.stderr.write(push_result.stderr)
    raise SystemExit("本地提交已创建，但 push 失败")

print(f"已提交并推送晋升记录：{task_id}")
PY
