"""在 cargo fetch --locked 后运行。只用本地依赖，临时包不改项目清单和锁文件。"""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()


def cargo(*args):
    print("cargo", *args, flush=True)
    subprocess.run(["cargo", *args], cwd=ROOT, check=True)


def check_fixture(directory, features=""):
    args = [
        "check", "--offline", "--no-default-features",
        "--manifest-path", str(directory / "Cargo.toml"),
    ]
    if features:
        args.extend(["--features", features])
    cargo(*args)


def fixture(directory, name, extra=""):
    # 沿用项目特性和依赖版本，不继承二进制、开发依赖或测试目标。
    manifest = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
    deps = manifest[manifest.index("[features]"):manifest.index("[dev-dependencies]")]
    directory.mkdir()
    (directory / "Cargo.toml").write_text(
        f"""[workspace]
[package]
name = "{name}"
version = "0.0.0"
edition = "2021"
publish = false

[lib]
path = "src/lib.rs"

{deps}
{extra}
""",
        encoding="utf-8",
    )
    # 临时包的根包名不同，允许 Cargo 仅在临时目录更新锁文件。
    shutil.copyfile(ROOT / "Cargo.lock", directory / "Cargo.lock")


def isolated_core(directory):
    # 按层累加编译，不装入组合存储、SQLite、JSONL 或可选连接模块。
    fixture(directory, "isolated-core")
    src = directory / "src"
    src.mkdir()
    modules = []
    for layer in [
        "contracts types storage_error",
        "inbox inbox_flow session ledger session_state",
        "assembler ports compaction recovery tool_execution agent",
        # 按依赖顺序单独加入 L3 模块，避免任务契约和调度器反向依赖运行时。
        "task_store",
        "scheduler",
        "task_runtime",
        "agent_task",
    ]:
        for name in layer.split():
            module = ROOT / "src" / name
            if module.with_suffix(".rs").exists():
                shutil.copyfile(module.with_suffix(".rs"), src / f"{name}.rs")
            if module.is_dir():
                shutil.copytree(module, src / name)
            modules.append(f"pub mod {name};")
        (src / "lib.rs").write_text("\n".join(modules) + "\n", encoding="utf-8")
        print("Checking through", layer, flush=True)
        check_fixture(directory, "task-runtime" if layer == "agent_task" else "")


def external_consumer(directory):
    # 以独立 crate 编译实际外层源码，禁止依赖内核的 crate 私有符号。
    fixture(
        directory, "public-consumer", f"""
[dependencies.fasthi-loop]
path = {json.dumps(ROOT.as_posix(), ensure_ascii=False)}
default-features = false
features = ["task-runtime"]
""",
    )
    src = directory / "src"
    src.mkdir()
    modules = ["pub use fasthi_loop::*;"]
    for name, file in [("host", "host.rs"), ("llm", "llm/mod.rs"), ("tools", "tools.rs")]:
        if name == "tools":
            shutil.copyfile(ROOT / "src" / file, src / file)
            shutil.copytree(ROOT / "src" / name, src / name)
            modules.append(f"pub mod {name};")
        else:
            path = (ROOT / "src" / file).as_posix()
            modules.append(f'#[path = r#"{path}"#] pub mod {name};')
    (src / "lib.rs").write_text("\n".join(modules) + "\n", encoding="utf-8")
    features = "host,llm,file-tools,fasthi-loop/host,fasthi-loop/llm,fasthi-loop/file-tools"
    check_fixture(directory, features)
    check_fixture(directory, features + ",sqlite,fasthi-loop/sqlite")


if __name__ == "__main__":
    TARGET.mkdir(parents=True, exist_ok=True)
    os.environ["CARGO_TARGET_DIR"] = str(TARGET)
    with tempfile.TemporaryDirectory(dir=TARGET) as tmp:
        isolated_core(Path(tmp) / "core")
        external_consumer(Path(tmp) / "consumer")
