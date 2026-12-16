#!/usr/bin/env python3
"""从 pi-ai 快照提取 provider 通讯录连接元数据。

只提取每家“用哪个线协议、baseURL、密钥环境变量、鉴权大类”这类目录事实；
模型能力 / 价格 / 上下文窗口在 pi 里是 models.generated.ts 生成物，由单独的
模型目录转换处理，不在本脚本范围。提取不到的字段置 null，绝不臆造。

用法：
  extract_pi_providers.py <pi packages/ai/src/providers 目录> [输出 json]
"""
import json
import re
import sys
from pathlib import Path

ID = re.compile(r'\bid:\s*"([^"]+)"')
NAME = re.compile(r'\bname:\s*"([^"]+)"')
BASE_URL = re.compile(r'\bbaseUrl:\s*"([^"]+)"')
# baseUrl 也可能引用文件级常量（如 openrouter 的 OPENROUTER_BASE_URL）。
BASE_IDENT = re.compile(r"\bbaseUrl:\s*([A-Za-z0-9_]+)\b")
CONST_URL = re.compile(
    r'\b(?:const|let|var)\s+([A-Za-z0-9_]+)\s*=\s*"(https?://[^"]+)"'
)
ENV_AUTH = re.compile(r'envApiKeyAuth\([^,]*,\s*\[([^\]]*)\]', re.S)
ENV_LITERAL = re.compile(r'"([A-Z][A-Z0-9_]{2,})"')
# 任意 *Api(...) 工厂调用；cloudflareStreams(openAIResponsesApi()) 这类包装器自身
# 不以 Api 结尾，因此全局抓 token 时只会命中被包装的真实协议工厂。
API_TOKEN = re.compile(r"\b([A-Za-z0-9_]+)Api\b")

# 工厂名（去掉 Api 后缀、小写）→ 本仓标准线协议。顺序敏感：codex 必须先于 responses，
# 因为 codexresponses 含 responses 子串；azureOpenAIResponses 归并到标准 Responses，
# 其 Azure 特有鉴权 / 端点差异由 auth 与 base_url 覆盖处理，不改线事件翻译。
API_RULES = [
    ("openAICodexResponses", ("codexresponses",)),
    ("openAIResponses", ("openairesponses",)),
    ("openAICompletions", ("openaicompletions",)),
    ("anthropicMessages", ("anthropicmessages",)),
    ("googleGenerativeAI", ("googlegenerativeai",)),
    ("googleVertex", ("googlevertex",)),
    ("googleInteractions", ("googleinteractions",)),
    ("bedrockConverseStream", ("bedrockconversestream",)),
    ("mistralConversations", ("mistralconversations",)),
]


def classify_api(factory: str) -> str | None:
    """把单个工厂名（如 azureOpenAIResponses）归并到标准协议标识；非对话协议返回 None。"""
    norm = factory.lower()
    for standard, needles in API_RULES:
        if any(n in norm for n in needles):
            return standard
    return None


def api_region(body: str) -> str:
    """切出 `api:` 配置区间：map 形式取配平花括号块，单值形式取其后一小段。"""
    m = re.search(r"\bapi\s*:\s*", body)
    if not m:
        return ""
    i = m.end()
    if i < len(body) and body[i] == "{":
        depth = 0
        for j in range(i, len(body)):
            if body[j] == "{":
                depth += 1
            elif body[j] == "}":
                depth -= 1
                if depth == 0:
                    return body[i : j + 1]
        return body[i:]
    # 单值 api: fooApi(), 可能跨少量行；400 字符足以覆盖调用与尾随包装。
    return body[i : i + 400]


def extract_apis(body: str) -> list[str]:
    """提取一家 provider 支持的全部标准线协议，去重保序。

    pi 既可能写单值 `api: fooApi()`，也可能写按模型选择的 map
    `api: { "openai-completions": ..., "anthropic-messages": ... }`；
    map 的键是 pi 内部 api id（可能带 azure/cloudflare 前缀），值里的真实
    `*Api` 工厂才决定线协议，因此统一在整个 api 区间内抓工厂名。
    """
    region = api_region(body)
    found: list[str] = []
    for token in API_TOKEN.findall(region):
        standard = classify_api(token)
        if standard and standard not in found:
            found.append(standard)
    return found


# 非静态 env-key 的鉴权 / 连接方式，只标注大类；真实凭证流程是独立适配器，
# 不在此假装已实现。
SPECIAL_AUTH = [
    ("oauth", ("oauth", "OAuth", "createOAuth")),
    ("bedrock", ("bedrock", "Bedrock", "aws")),
    ("vertex", ("vertex", "Vertex", "google-auth-library")),
    ("cloudflare", ("cloudflare", "Cloudflare")),
    ("github_copilot", ("copilot", "Copilot")),
    ("radius", ("radius", "Radius")),
]


def auth_kind(text: str, env_vars: list[str]) -> str:
    if env_vars:
        return "env_api_key"
    for kind, needles in SPECIAL_AUTH:
        if any(n in text for n in needles):
            return kind
    return "unknown"


def parse_file(path: Path) -> dict | None:
    if path.name.endswith(".models.ts") or path.name in {
        "compat-schema.ts",
        "model-schema.ts",
        "schema-builders.ts",
        "cloudflare-auth.ts",
        "opencode-headers.ts",
        "radius-config.ts",
    }:
        return None

    text = path.read_text(encoding="utf-8", errors="replace")
    # 只在 provider 工厂调用块内取 id/endpoint，避免两处误匹配：
    # 1) import 行 `import { createProvider }` 的花括号；
    # 2) 鉴权选项自己的 id（如 vertex 的 "api-key"、bedrock 的 "bearer-token"）。
    # 容忍 createProvider<"api">({...}) 泛型与换行空白。
    call = re.search(r"createProvider(?:<[^;]*?>)?\s*\(\s*\{", text, re.S)
    body = text[call.start():] if call else text
    m_id = ID.search(body)
    if not m_id:
        return None

    env_vars: list[str] = []
    for block in ENV_AUTH.findall(body):
        for var in ENV_LITERAL.findall(block):
            if var not in env_vars:
                env_vars.append(var)

    apis = extract_apis(body)

    # baseURL：先字面量；若是文件级常量引用则解析常量；函数动态拼接（Azure/区域）留空。
    const_urls = dict(CONST_URL.findall(text))
    m_base = BASE_URL.search(body)
    base_url = m_base.group(1) if m_base else None
    if base_url is None:
        m_ident = BASE_IDENT.search(body)
        if m_ident:
            base_url = const_urls.get(m_ident.group(1))

    return {
        "id": m_id.group(1),
        "name": (NAME.search(body).group(1) if NAME.search(body) else None),
        "base_url": base_url,
        "env": env_vars,
        # 多协议 provider（pi 的 api map，按模型选择）api 置 null，完整集合见 apis；
        # 恰好一个标准协议时同时回填 api，兼容单协议目录读取。
        "api": (apis[0] if len(apis) == 1 else None),
        "apis": apis,
        "auth_kind": auth_kind(text, env_vars),
        "source": path.name,
    }


def main() -> int:
    if len(sys.argv) < 2:
        print(
            "usage: extract_pi_providers.py <pi-ai/src/providers> [out.json]",
            file=sys.stderr,
        )
        return 2
    src = Path(sys.argv[1])
    rows = []
    for path in sorted(src.glob("*.ts")):
        row = parse_file(path)
        if row:
            rows.append(row)
    rows.sort(key=lambda r: r["id"])

    if len(sys.argv) > 2:
        out = Path(sys.argv[2])
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(rows, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    by_api: dict[str, int] = {}
    by_auth: dict[str, int] = {}
    for r in rows:
        key = r["api"] or ("multi:" + "+".join(r["apis"]) if r["apis"] else "?")
        by_api[key] = by_api.get(key, 0) + 1
        by_auth[r["auth_kind"]] = by_auth.get(r["auth_kind"], 0) + 1

    print(f"providers={len(rows)}")
    print("by_api=" + json.dumps(by_api, ensure_ascii=False, sort_keys=True))
    print("by_auth=" + json.dumps(by_auth, ensure_ascii=False, sort_keys=True))
    missing_api = [r["id"] for r in rows if not r["apis"]]
    missing_base = [r["id"] for r in rows if not r["base_url"]]
    print("missing_api=" + json.dumps(missing_api, ensure_ascii=False))
    print("dynamic_base=" + json.dumps(missing_base, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
