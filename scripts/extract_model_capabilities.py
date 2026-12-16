#!/usr/bin/env python3
"""把 models.dev v2 模型目录压成 FasTI 实际消费的能力表。

数据源（pi `catalog/sources/models-dev.ts` 同一个）：
    https://models.dev/experimental/v2.0/api.json

只保留 pi 通讯录（data/pi-providers.json）里的 provider、且 `type == "chat"` 的模型，
字段限定为翻译器/装配真正使用的子集：
- tools：是否支持函数调用；
- reasoning / effort：思考能力与可选档位（统一七档里的六档，none 单独记 supports_off）；
- max_output_tokens / context_window：输出与上下文上限；
- cache：隐式缓存或显式缓存 TTL（如 Anthropic 5m/1h）。

价格、模态、实时/图像模型等当前内核不消费，一律不落地，避免生成文件膨胀。
未在 effort 列表出现的思考档按 pi `getEffortThinkingLevelMap` 的语义视为显式不支持。

用法：
    python3 extract_model_capabilities.py <models-dev-v2.json> \
        [--providers data/pi-providers.json] [--out data/model-capabilities.json]

原始 13MB JSON 不入库；本脚本只产出精简表。需要刷新时重新下载源文件再跑一次。
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

# pi catalog/reasoning.ts 的六档（off 由 none 单独表达）。
THINK_LEVELS = ["minimal", "low", "medium", "high", "xhigh", "max"]


def normalize_effort(raw) -> tuple[bool, list[str]]:
    """返回 (supports_off, 支持的统一档位)。

    models.dev 的 effort 数组可能含 None / "default" 等 pi 明确丢弃的值；
    只保留统一词表内的档位，去重并按标准顺序输出。
    """
    if not isinstance(raw, list):
        return False, []
    values = {v for v in raw if isinstance(v, str)}
    supports_off = "none" in values
    levels = [level for level in THINK_LEVELS if level in values]
    return supports_off, levels


def has_positive_cache_write(cost: dict) -> bool:
    """是否存在正的缓存写入价（pi 用 `cost.cacheWrite > 0` 判定 OpenAI Responses
    的显式缓存模式 `supportsExplicitPromptCacheMode`，见 catalog/providers/openai.ts）。

    models.dev v2 的写入价嵌在 `cost.text.input.cache.write`，可能是数字或按 TTL
    分档的对象（{"5m": ..., "1h": ...}）；这里只回答“是否为正”，不复制价格本身。
    """
    if not isinstance(cost, dict):
        return False

    def positive(node) -> bool:
        if isinstance(node, (int, float)):
            return node > 0
        if isinstance(node, dict):
            return any(positive(v) for v in node.values())
        if isinstance(node, list):
            return any(positive(v) for v in node)
        return False

    text = cost.get("text")
    candidates = []
    if isinstance(text, dict):
        inp = text.get("input")
        if isinstance(inp, dict):
            cache = inp.get("cache")
            if isinstance(cache, dict) and "write" in cache:
                candidates.append(cache["write"])
    if "cache_write" in cost:
        candidates.append(cost["cache_write"])
    return any(positive(c) for c in candidates)


def convert_model(model: dict) -> dict | None:
    if model.get("type") != "chat":
        return None

    caps = model.get("capabilities") if isinstance(model.get("capabilities"), dict) else {}
    reasoning = caps.get("reasoning") if isinstance(caps.get("reasoning"), dict) else {}
    tools = caps.get("tools") if isinstance(caps.get("tools"), dict) else {}
    cache = caps.get("cache") if isinstance(caps.get("cache"), dict) else {}
    limit = model.get("limit") if isinstance(model.get("limit"), dict) else {}

    supports_off, effort = normalize_effort(reasoning.get("effort"))
    reasoning_supported = bool(reasoning.get("supported")) or bool(effort)

    out: dict = {
        "tools": bool(tools.get("supported")),
        "reasoning": reasoning_supported,
    }
    if reasoning_supported:
        out["effort"] = effort
        out["supports_reasoning_off"] = supports_off or bool(reasoning.get("toggle"))

    if isinstance(limit.get("output"), int):
        out["max_output_tokens"] = limit["output"]
    if isinstance(limit.get("context"), int):
        out["context_window"] = limit["context"]

    cache_out: dict = {}
    if cache.get("implicit") is True:
        cache_out["implicit"] = True
    explicit = cache.get("explicit")
    if isinstance(explicit, dict):
        ttl = explicit.get("ttl")
        if isinstance(ttl, list) and ttl:
            cache_out["explicit_ttl"] = [str(x) for x in ttl]
    if cache_out:
        out["cache"] = cache_out

    cost = model.get("cost")
    if has_positive_cache_write(cost if isinstance(cost, dict) else {}):
        out["supports_explicit_cache"] = True

    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("source", help="models.dev experimental/v2.0/api.json 本地文件")
    ap.add_argument("--providers", default="data/pi-providers.json")
    ap.add_argument("--aliases", default="data/pi-modelsdev-aliases.json")
    ap.add_argument("--out", default="data/model-capabilities.json")
    args = ap.parse_args()

    catalog = json.loads(Path(args.source).read_text(encoding="utf-8"))

    aliases: dict[str, str] = {}
    inline_only: set[str] = set()
    aliases_path = Path(args.aliases)
    if aliases_path.exists():
        alias_doc = json.loads(aliases_path.read_text(encoding="utf-8"))
        aliases = alias_doc.get("aliases", {})
        inline_only = set(alias_doc.get("inline_only", {}).keys())

    provider_ids: set[str] | None = None
    providers_path = Path(args.providers)
    if providers_path.exists():
        pi_providers = json.loads(providers_path.read_text(encoding="utf-8"))
        items = (
            pi_providers.get("providers", pi_providers)
            if isinstance(pi_providers, dict)
            else pi_providers
        )
        provider_ids = {p["id"] for p in items if isinstance(p, dict) and p.get("id")}

    result: dict = {
        "schema": "fasthi.model_capabilities.v1",
        "source": "https://models.dev/experimental/v2.0/api.json",
        "think_levels": THINK_LEVELS,
        "providers": {},
    }

    wanted = sorted(provider_ids) if provider_ids is not None else sorted(catalog.keys())
    missing: list[str] = []
    inline: list[str] = []
    total_models = 0

    for pid in wanted:
        source_id = aliases.get(pid, pid)
        entry = catalog.get(source_id)
        if not isinstance(entry, dict) or not isinstance(entry.get("models"), dict):
            # 别名表已核实为 pi 内联/专用目录的，单独归类，不算“缺映射”。
            (inline if pid in inline_only else missing).append(pid)
            continue
        models = entry["models"]

        converted: dict[str, dict] = {}
        for mid, model in models.items():
            if not isinstance(model, dict):
                continue
            item = convert_model(model)
            if item is not None:
                converted[mid] = item

        if converted:
            result["providers"][pid] = {"models": converted}
            total_models += len(converted)
        elif pid in inline_only:
            inline.append(pid)
        else:
            missing.append(pid)

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    print(f"providers={len(result['providers'])} chat_models={total_models}")
    if missing:
        print("source-missing providers:", ", ".join(missing))
    if inline:
        print("inline/special-source providers (no public catalog):", ", ".join(inline))


if __name__ == "__main__":
    main()
