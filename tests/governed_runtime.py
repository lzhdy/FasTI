"""Run the actual interactive executable twice against a local OpenAI SSE stub."""
import hashlib
import json
import os
from pathlib import Path
from contextlib import closing
import shutil
import sqlite3
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from tempfile import TemporaryDirectory
from threading import Thread
import time
import traceback

API_KEY = "local-fixture-key-never-forward-to-services"
MEMORY = "Remember the phrase blue lantern."
REPO = Path(__file__).resolve().parents[1]


def definition(factor, name="scale"):
    return {
        "name": name,
        "description": f"Multiply by {factor}",
        "input_schema": {"type": "object", "required": ["n"], "properties": {"n": {"type": "integer"}}},
        "executor": "quickjs",
        "implementation": {"source": f"({{n}}) => n * {factor}"},
    }


def script_digest(script):
    return "sha256:" + hashlib.sha256(script.encode("utf-8")).hexdigest()


def script_definition(script, version, schema=None, name="ps_tool"):
    if schema is None:
        schema = {
            "type": "object", "additionalProperties": False,
            "properties": {"value": {"type": "integer"}}, "required": ["value"],
        }
    return {
        "name": name,
        "description": f"Authorized script tool {version}",
        "input_schema": {"type": "object", "required": ["n"], "properties": {"n": {"type": "integer"}}},
        "executor": "powershell",
        "implementation": {
            "script": script,
            "version": version,
            "digest": script_digest(script),
            "output_schema": schema,
        },
    }


def powershell_runtime(bin_dir):
    if os.name == "nt":
        root = os.environ.get("SystemRoot", r"C:\Windows")
        return os.path.join(root, r"System32\WindowsPowerShell\v1.0\powershell.exe")
    return str(bin_dir / "fasti-script-fixture")


def success_script():
    if os.name == "nt":
        return ("$req = [Console]::In.ReadToEnd() | ConvertFrom-Json; "
                "$out = @{ value = [int]$req.n * 2 } | ConvertTo-Json -Compress; "
                "[Console]::Out.Write($out)")
    return "multiply 2"


def invalid_script():
    if os.name == "nt":
        return "[Console]::Out.Write('not-json')"
    return "invalid"


def marker_script(path):
    if os.name == "nt":
        escaped = str(path).replace("'", "''")
        return f"[System.IO.File]::WriteAllText('{escaped}', 'run')"
    return f"marker {path}"


def submit_script(definition_value, version, evidence):
    return {
        "operation": "create_tool",
        "definition": definition_value,
        "goal": "Grow a governed script tool",
        "implementation_version": version,
        "evidence_ids": [evidence],
        "acceptance": {"status": "applied"},
        "permissions": [{"resource": "tool", "action": "create"}],
        "extension": {"tool_contract": "v1"},
    }


def call(name, id_, args):
    return {
        "tool_calls": [{
            "index": 0, "id": id_, "type": "function",
            "function": {"name": name, "arguments": json.dumps(args)},
        }],
    }, "tool_calls"


def answer(text):
    return {"content": text}, "stop"


def reply(request, id_):
    content = next(m["content"] for m in request["messages"]
                   if m.get("role") == "tool" and m.get("tool_call_id") == id_)
    result = json.loads(content)
    assert result["call_id"] == id_
    if result["status"] == "ok":
        assert result["error"] is None
        return str(result["data"])
    return result["error"]["message"]


def tools(request):
    return {t["function"]["name"] for t in request.get("tools", [])}


def records(state):
    with closing(sqlite3.connect(state / "decisions.sqlite")) as db:
        return {json.loads(r)["id"]: (json.loads(r), json.loads(status))
                for r, status in db.execute("SELECT record,status FROM decisions")}


def growth_state(state):
    with closing(sqlite3.connect(state / "decisions.sqlite", timeout=5)) as db:
        applications = []
        for record, status in db.execute(
                "SELECT record,status FROM growth_applications ORDER BY rowid ASC"):
            item = json.loads(record)
            item["status"] = json.loads(status)
            applications.append(item)
        feedback = []
        for record, status in db.execute(
                "SELECT record,status FROM growth_feedback ORDER BY rowid ASC"):
            item = json.loads(record)
            item["status"] = json.loads(status)
            feedback.append(item)
    return applications, feedback


def wait_growth(state, predicate, label):
    until = time.monotonic() + 10
    last = None
    while time.monotonic() < until:
        try:
            state_now = growth_state(state)
        except sqlite3.OperationalError as error:
            last = error
            time.sleep(0.03)
            continue
        last = state_now
        if predicate(*state_now):
            return state_now
        time.sleep(0.03)
    raise AssertionError(f"growth state did not reach {label}: {last}")


def message_with(request, *needles):
    return any(
        all(needle in str(message.get("content") or "") for needle in needles)
        for message in request["messages"] if message.get("role") != "tool"
    )


def read_facts(state):
    journal = state / "facts" / "facts.jsonl"
    if not journal.exists():
        return []
    # Only inspect lines that the independent observer has already written.
    return [json.loads(line) for line in journal.read_bytes().split(b"\n")[:-1]]


def wait_facts(state, expected):
    until = time.monotonic() + 5
    while time.monotonic() < until:
        facts = read_facts(state)
        if all(any(test(fact) for fact in facts) for test in expected):
            return facts
        time.sleep(0.03)
    raise AssertionError("independent observer did not persist correlated facts")


def phase_one(step, request, state):
    if step == 0:
        assert MEMORY in [m.get("content") for m in request["messages"]]
        assert "scale" not in tools(request)
        return call("create_tool", "first-create", definition(2))
    if step == 1:
        assert "scale" in tools(request)
        return call("scale", "first-scale", {"n": 7})
    if step == 2:
        assert reply(request, "first-scale") == "14"
        return call("update_tool", "first-update", definition(3))
    if step == 3:
        return call("scale", "updated-scale", {"n": 8})
    if step == 4:
        assert reply(request, "updated-scale") == "24"
        return call("create_tool", "ephemeral-create", definition(4, "ephemeral"))
    if step == 5:
        assert "ephemeral" in tools(request)
        return answer("I remember blue lantern.")
    assert step == 6
    expected = []
    for decision_id, (record, status) in records(state).items():
        change = record["proposal"]["change"]
        if change["target"]["kind"] != "tool":
            continue
        assert status == "Succeeded"
        expected += [
            lambda f, id_=decision_id: f["kind"] == "execution.apply"
            and f["operation_id"] == id_ and f["status"] == "ok"
            and f.get("session_id", "").startswith("executor-"),
            lambda f, id_=decision_id: f["kind"] == "decision.decided"
            and f["operation_id"] == id_ and f["status"] == "approved",
        ]
        if change["operation"] in ("create_tool", "update_tool"):
            refs = record["proposal"]["references"]
            assert refs["run_id"] and refs["operation_id"] and refs["call_id"], refs
            expected.append(lambda f, ref=refs: f["kind"] == "tool.call.committed"
                            and f["run_id"] == ref["run_id"] and f["call_id"] == ref["call_id"])
    wait_facts(state, expected)
    return answer("Pinned.")


def phase_two(step, request, state):
    if step == 0:
        assert MEMORY in [m.get("content") for m in request["messages"]]
        assert "scale" in tools(request) and "ephemeral" not in tools(request)
        return call("scale", "restored-scale", {"n": 9})
    if step == 1:
        assert reply(request, "restored-scale") == "27"
        return call("create_tool", "forbidden-create", definition(9, "forbidden"))
    if step == 2:
        assert "拒绝" in reply(request, "forbidden-create")
        assert "forbidden" not in tools(request)
        deny = [id_ for id_, (r, status) in records(state).items()
                if status == "Denied" and r["proposal"]["change"]["target"]["id"] == "forbidden"]
        assert len(deny) == 1
        wait_facts(state, [
            lambda f: f["kind"] == "decision.decided" and f["operation_id"] == deny[0]
            and f["status"] == "denied",
            lambda f: f["kind"] == "handover.recovered" and f["data"]["generation"] == 1
            and not f["data"]["paused"],
        ])
        return answer("Recovered blue lantern.")
    assert step == 3
    assert "scale" not in tools(request)  # after unload
    return answer("Ordinary dialogue continues.")


def unavailable(step, request, _state):
    if step == 0:
        assert "scale" in tools(request)
        return call("update_tool", "paused-update", definition(10))
    if step == 1:
        assert "暂停" in reply(request, "paused-update")
        return call("scale", "still-scale", {"n": 10})
    assert step == 2
    assert reply(request, "still-scale") == "30"
    return answer("Existing tools still work.")


def chat(program, env, state, script, steps, inputs, exact_steps=True):
    errors = []
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            try:
                assert self.path == "/v1/chat/completions"
                assert self.headers["Authorization"] == f"Bearer {API_KEY}"
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                seen.append(data)
                response = script(len(seen) - 1, data, state)
                if response is None:
                    self.send_error(503, "Temporary outage")
                    return
                delta, finish = response
                frames = [
                    {"choices": [{"delta": {"role": "assistant", **delta}, "finish_reason": None}]},
                    {"choices": [{"delta": {}, "finish_reason": finish}]},
                ]
                body = ("".join(f"data: {json.dumps(frame)}\n\n" for frame in frames)
                        + "data: [DONE]\n\n").encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception:
                errors.append(traceback.format_exc())
                self.send_error(400)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            output = subprocess.run(
                [program], input=inputs, env={**env, "FASTI_BASE_URL": f"http://127.0.0.1:{server.server_port}/v1"},
                capture_output=True, encoding="utf-8", timeout=60, check=False,
            )
        finally:
            server.shutdown()
            thread.join()
    details = output.stdout + output.stderr
    assert API_KEY not in details
    assert not errors, "\n".join(errors) + details
    assert output.returncode == 0 and (
        len(seen) == steps if exact_steps else 1 <= len(seen) <= steps
    ), details
    return details


def evidence_run(program, env, state, policy, allow_repair):
    # Both paths use the real decision process and the same original failure.
    state.mkdir()
    rule_path = REPO / "examples/interactive_agent/evidence-rule.example.json"
    rule = json.loads(rule_path.read_text(encoding="utf-8"))
    policy = json.loads(json.dumps(policy))
    policy["rules"].append({
        "proposer": {"kind": "model", "id": "agent-model"}, "target_kind": "tool",
        "target_id": "sum_values", "operations": ["create_tool"],
    })
    if allow_repair:
        policy["rules"].append({
            "proposer": {"kind": "system", "id": "evidence_growth"}, "target_kind": "tool",
            "target_id": "sum_values", "operations": ["update_tool"],
        })
    policy_path = state / "policy.json"
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    current = {
        "name": "sum_values", "description": "Sum integer values",
        "input_schema": {"type": "object", "required": ["values"],
                         "properties": {"values": {"type": "array"}}},
        "executor": rule["executor"], "implementation": rule["before"],
    }

    valid = {"values": [4, 5]}
    mixed = {"values": [2, None, 5]}

    def script(step, request, state):
        if step == 0:
            return call("create_tool", "sum-create", current)
        assert "sum_values" in tools(request)
        if step == 1:
            return call("sum_values", "sum-integers", valid)
        if step == 2:
            assert reply(request, "sum-integers") == "9"
            return answer("Integer sum works.")
        if step == 3:
            assert len(records(state)) == 2  # /check without a failure made no proposal
            return call("sum_values", "sum-failed", mixed)
        if step == 4:
            assert "sum: null item" in reply(request, "sum-failed")
            return answer("Null was rejected.")
        if step == 5:
            return call("sum_values", "sum-retry", mixed)
        if step == 6:
            value = reply(request, "sum-retry")
            if allow_repair:
                assert value == "7", value
            else:
                assert "sum: null item" in value, value
            return call("sum_values", "sum-integers-again", valid)
        assert step == 7
        assert reply(request, "sum-integers-again") == "9"
        return answer("Still talking normally.")

    out = chat(program, {
        **env, "FASTI_GOVERNED_DIR": str(state), "FASTI_DECISION_POLICY": str(policy_path),
        "FASTI_EVIDENCE_RULE": str(rule_path),
    }, state, script, 8,
        "Create and test sum.\n/check sum_values\nTry null.\n/check sum_values\n"
        "/check sum_values\nTry the same values again, then check integers.\n/exit\n")
    assert out.count("没有可用的失败证据") == 2, out
    assert "Still talking normally." in out
    assert ("已更新至 v2" if allow_repair else "证据提案被拒绝") in out
    repairs = [(id_, record, status) for id_, (record, status) in records(state).items()
               if record["proposal"]["proposer"]["id"] == "evidence_growth"]
    assert len(repairs) == 1, repairs
    decision_id, decision, status = repairs[0]
    assert status == ("Succeeded" if allow_repair else "Denied")
    change = decision["proposal"]["change"]
    assert change["target"] == {"kind": "tool", "id": "sum_values", "version": 1}
    assert change["payload"] == {**current, "implementation": rule["after"]}
    facts = read_facts(state)
    refs = decision["proposal"]["references"]
    facts_by_id = {fact["id"]: fact for fact in facts}
    cited = [facts_by_id[int(id_.split(":")[1])] for id_ in refs["evidence_ids"]]
    failure, tool, model = cited
    assert failure["kind"] == "tool.execution.ended" and failure["status"] == "error"
    assert "sum: null item" in failure["error"]["message"]
    assert failure["call_id"] == tool["call_id"] == refs["call_id"] == "sum-failed"
    assert failure["run_id"] == tool["run_id"] == model["run_id"] == refs["run_id"]
    assert failure["operation_id"] == tool["operation_id"] == refs["operation_id"]
    assert tool["data"]["name"] == "sum_values" and tool["data"]["version"] == "1"
    assert model["data"]["model"] == "fixture"

    retry = next(f for f in facts if f["kind"] == "tool.execution.started"
                 and f["call_id"] == "sum-retry")
    assert retry["data"]["version"] == ("2" if allow_repair else "1")
    applied = [f for f in facts if f["kind"] == "execution.apply"
               and f["operation_id"] == decision_id]
    if allow_repair:
        assert applied and applied[0]["status"] == "ok"
        assert applied[0]["session_id"].startswith("executor-")
        update = next(f for f in facts if f["kind"] == "runtime.evidence.updated"
                      and f["operation_id"] == decision_id)
        assert update["data"]["evidence_ids"] == refs["evidence_ids"]
        assert (update["data"]["from_version"], update["data"]["to_version"]) == (1, 2)
        assert update["session_id"] == retry["session_id"]
        assert update["id"] < retry["id"]
    else:
        assert not applied

def recovery_replacement(program, env, state, policy, approve):
    state.mkdir()
    policy = json.loads(json.dumps(policy))
    if approve:
        policy["rules"].append({
            "proposer": {"kind": "user", "id": "local_cli"}, "target_kind": "module",
            "target_id": "recovery_policy", "operations": ["replace"],
        })
    policy_path = state / "policy.json"
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    env = {**env, "FASTI_GOVERNED_DIR": str(state), "FASTI_DECISION_POLICY": str(policy_path)}

    def script(step, request, _state):
        user = next(m["content"] for m in reversed(request["messages"]) if m["role"] == "user")
        if step == 0:
            assert user == "Healthy before."
            return answer("Healthy request succeeded.")
        if step == 1:
            assert user == "Transient."
            assert all(r["proposal"]["change"]["target"]["kind"] != "module"
                       for r, _ in records(state).values())
            return None
        changes = [status for r, status in records(state).values()
                   if r["proposal"]["change"]["target"]["kind"] == "module"]
        assert changes == (["Succeeded"] if approve else ["Denied"]), changes
        if step == 2:
            assert user == "Transient."
            return None
        if approve and step == 3:
            assert user == "Transient."
            return answer("Recovered after one retry.")
        if step == (4 if approve else 3):
            assert user == "Healthy after."
            return answer("Healthy request still succeeded.")
        assert approve and step in (5, 6) and user == "Persistent outage."
        return None

    out = chat(program, {**env, "FASTI_GOVERN_RECOVERY": "1"}, state, script,
               7 if approve else 4,
               "Healthy before.\nTransient.\n/recovery bounded-retry\nTransient.\n"
               "Healthy after.\n" + ("Persistent outage.\n" if approve else "") + "/exit\n")
    assert "Healthy request succeeded." in out and "Healthy request still succeeded." in out
    assert ("Recovered after one retry." if approve else "策略更替被拒绝") in out, out
    changes = [(id_, r, status) for id_, (r, status) in records(state).items()
               if r["proposal"]["change"]["target"]["kind"] == "module"]
    assert len(changes) == 1
    id_, record, status = changes[0]
    assert status == ("Succeeded" if approve else "Denied")
    assert record["proposal"]["change"] == {
        "target": {"kind": "module", "id": "recovery_policy", "version": 1},
        "operation": "replace", "scope": "interactive-runtime",
        "payload": {"selection": "bounded-retry"},
    }
    facts = read_facts(state)
    switch = next(f for f in facts if f["kind"] == "module.recovery.replace" and f["operation_id"] == id_)
    assert (switch["status"], switch["data"]["version"]) == (("ok", 2) if approve else ("denied", 1))
    assert switch["data"]["decision_id"] == id_
    actual_exec = [f for f in facts if f["kind"] == "execution.apply" and f["operation_id"] == id_]
    if approve:
        assert len(actual_exec) == 1 and actual_exec[0]["status"] == "ok"
        assert actual_exec[0]["session_id"].startswith("executor-")
        assert actual_exec[0]["data"]["target_kind"] == "module"
    else:
        assert not actual_exec
    actions = [f for f in facts if f["kind"] == "module.recovery.action"]
    assert [(f["data"]["version"], f["data"]["action"]) for f in actions] == (
        [(1, "give_up"), (2, "retry"), (2, "retry"), (2, "give_up")] if approve
        else [(1, "give_up"), (1, "give_up")])
    for action in actions:
        data = action["data"]
        assert action["run_id"]
        assert data["decision_id"] == (id_ if data["version"] == 2 else None)
        assert any(f["kind"] == "model.attempt.ended" and f["run_id"] == action["run_id"]
                   and f["status"] == "error" for f in facts), action
    retries = [f for f in facts if f["kind"] == "model.retry_scheduled"]
    assert len(retries) == (2 if approve else 0)

    saved = json.loads((state / "recovery-policy.json").read_text(encoding="utf-8"))
    assert saved == ({"selection": "bounded-retry", "version": 2, "decision_id": id_}
                     if approve else {"selection": "no-retry", "version": 1, "decision_id": None})
    if not approve:
        return
    prior = records(state)
    instance_path = state / "execution.json"
    first = json.loads(instance_path.read_text(encoding="utf-8"))
    last_id = max(f["id"] for f in facts)

    def after_restart(step, request, _state):
        user = next(m["content"] for m in reversed(request["messages"]) if m["role"] == "user")
        assert user == "Transient."
        if step == 0:
            return None
        assert step == 1
        return answer("Restored strategy recovered.")

    # Recovery is selected from durable state on the next run.
    out = chat(program, env, state, after_restart, 2, "Transient.\n/exit\n")
    assert "Restored strategy recovered." in out
    assert prior == records(state)
    second = json.loads(instance_path.read_text(encoding="utf-8"))
    assert first["generation"] == second["generation"] == 1
    assert first["active_pid"] != second["active_pid"]
    facts = [f for f in read_facts(state) if f["id"] > last_id]
    rerun = [f for f in facts if f["kind"] == "module.recovery.action"]
    assert len(rerun) == 1
    assert rerun[0]["data"]["version"] == 2 and rerun[0]["data"]["decision_id"] == id_
    assert rerun[0]["data"]["action"] == "retry"
    assert any(f["kind"] == "model.retry_scheduled" and f["run_id"] == rerun[0]["run_id"] for f in facts)


def growth_first(step, request, state):
    if step == 0:
        assert "grown" not in tools(request)
        assert "submit_growth_application" in tools(request)
        return call("submit_growth_application", "reject-submit", {
            "operation": "create_tool",
            "definition": definition(7, "grown"),
            "goal": "Grow a governed tool",
            "implementation_version": "reject",
            "evidence_ids": ["ev:grown-reject"],
            "acceptance": {"status": "applied"},
            "permissions": [{"resource": "tool", "action": "create"}],
            "extension": {"tool_contract": "v1"},
        })
    if step == 1:
        receipt = json.loads(reply(request, "reject-submit"))
        assert receipt["status"] == "pending_review", receipt
        assert receipt["screening_issues"] == [], receipt
        wait_growth(state, lambda apps, feedback: (
            len(apps) == 1 and apps[0]["status"] == "rejected"
            and len(feedback) == 1 and feedback[0]["status"] == "delivered"
            and feedback[0]["application_id"] == receipt["application_id"]
            and feedback[0]["approved"] is False
        ), "rejected feedback")
        assert "grown" not in tools(request)
        return call("growth_candidates", "reject-candidates", {})
    if step == 2:
        applications, _ = growth_state(state)
        rejected = next(record for record in applications if record["status"] == "rejected")
        assert message_with(request, rejected["id"], "被退回"), request["messages"]
        candidates = json.loads(reply(request, "reject-candidates"))
        assert len(candidates) == 1, candidates
        assert candidates[0]["application_id"] == rejected["id"]
        assert candidates[0]["status"] == "rejected"
        assert candidates[0]["review"]["approved"] is False
        assert candidates[0]["review"]["evidence_ids"] == ["ev:grown-reject"]
        assert "grown" not in tools(request)
        return answer("Growth rejected.")
    if step == 3:
        applications, _ = growth_state(state)
        rejected = next(record for record in applications if record["status"] == "rejected")
        assert "grown" not in tools(request)
        return call("submit_growth_application", "appeal-submit", {
            "operation": "create_tool",
            "definition": definition(7, "grown"),
            "goal": "Appeal the governed tool",
            "implementation_version": "approve",
            "evidence_ids": ["ev:grown-reject", "ev:grown-appeal"],
            "acceptance": {"status": "applied"},
            "permissions": [{"resource": "tool", "action": "create"}],
            "extension": {"tool_contract": "v1"},
            "relation": {"application_id": rejected["id"], "kind": "appeal"},
        })
    if step == 4:
        receipt = json.loads(reply(request, "appeal-submit"))
        assert receipt["status"] == "pending_review", receipt
        assert receipt["screening_issues"] == [], receipt
        wait_growth(state, lambda apps, feedback: (
            len(apps) == 2
            and sorted(app["status"] for app in apps) == ["approved", "rejected"]
            and len(feedback) == 2
            and all(item["status"] == "delivered" for item in feedback)
            and any(item["application_id"] == receipt["application_id"] and item["approved"]
                    for item in feedback)
        ), "approved feedback")
        return call("growth_candidates", "appeal-candidates", {})
    if step == 5:
        applications, _ = growth_state(state)
        approved = next(record for record in applications if record["status"] == "approved")
        rejected = next(record for record in applications if record["status"] == "rejected")
        assert message_with(request, approved["id"], "已获批准"), request["messages"]
        assert "grown" not in tools(request)
        candidates = json.loads(reply(request, "appeal-candidates"))
        assert len(candidates) == 2, candidates
        by_id = {candidate["application_id"]: candidate for candidate in candidates}
        assert by_id[approved["id"]]["status"] == "approved"
        assert by_id[approved["id"]]["review"]["approved"] is True
        assert by_id[approved["id"]]["review"]["evidence_ids"] == [
            "ev:grown-reject", "ev:grown-appeal"]
        assert by_id[approved["id"]]["application"]["relation"] == {
            "application_id": rejected["id"], "kind": "appeal"}
        assert by_id[rejected["id"]]["status"] == "rejected"
        assert by_id[rejected["id"]]["review"]["approved"] is False
        return answer("Growth approved.")
    if step == 6:
        assert "grown" in tools(request)
        return call("grown", "grown-call", {"n": 11})
    assert step == 7
    assert reply(request, "grown-call") == "77"
    return answer("Grown works.")


def growth_restored(step, request, _state):
    if step == 0:
        assert "grown" in tools(request)
        return call("grown", "restored-grown", {"n": 5})
    assert step == 1
    assert reply(request, "restored-grown") == "35"
    return answer("Restored grown works.")


def growth_flow(program, env, state, policy):
    state.mkdir()
    policy = json.loads(json.dumps(policy))
    policy["rules"].extend([
        {
            "proposer": {"kind": "model", "id": "agent-model"},
            "target_kind": "tool", "target_id": "grown",
            "operations": ["create_tool"],
            "implementation_version": "approve",
            "reason": "grown implementation approved",
        },
        {
            "proposer": {"kind": "user", "id": "local_cli"},
            "target_kind": "tool", "target_id": "grown",
            "operations": ["pin", "unpin", "unload"],
        },
    ])
    policy_path = state / "policy.json"
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    env = {**env, "FASTI_GOVERNED_DIR": str(state), "FASTI_DECISION_POLICY": str(policy_path)}

    out = chat(
        program, env, state, growth_first, 8,
        "Submit a rejected growth.\n/growth-load grown\nSubmit an approved appeal.\n"
        "/growth-load grown\nUse grown.\n/pin grown\n/exit\n",
    )
    for expected in ("Growth rejected.", "Growth approved.", "Grown works.",
                     "已加载获准成长候选 grown", "已固化工具 grown"):
        assert expected in out, out
    assert "[命令错误] 找不到工具 grown 已获准的成长候选" in out, out
    saved = json.loads((state / "tools.json").read_text(encoding="utf-8"))
    assert saved == [definition(7, "grown")], saved

    before_records = records(state)
    assert len(before_records) == 4, before_records
    created = [(id_, record, status) for id_, (record, status) in before_records.items()
               if record["proposal"]["change"]["operation"] == "create_tool"
               and record["proposal"]["change"]["target"]["id"] == "grown"]
    assert len(created) == 2, created
    assert sorted(status for _, _, status in created) == ["Denied", "Succeeded"], created
    pins = [(id_, record, status) for id_, (record, status) in before_records.items()
            if record["proposal"]["change"]["operation"] == "pin"
            and record["proposal"]["change"]["target"]["id"] == "grown"]
    assert len(pins) == 1 and pins[0][2] == "Succeeded", pins

    before_growth = growth_state(state)
    applications, feedback = before_growth
    assert len(applications) == 2, applications
    assert sorted(app["status"] for app in applications) == ["approved", "rejected"]
    assert len(feedback) == 2, feedback
    assert all(item["status"] == "delivered" and item["delivered_at_ms"] is not None
               for item in feedback)
    rejected = next(app for app in applications if app["status"] == "rejected")
    approved = next(app for app in applications if app["status"] == "approved")
    assert approved["application"]["relation"] == {
        "application_id": rejected["id"], "kind": "appeal"}
    assert approved["review"]["evidence_ids"] == ["ev:grown-reject", "ev:grown-appeal"]

    out = chat(program, env, state, growth_restored, 2,
               "/growth-load grown\nUse pinned grown.\n/exit\n")
    assert "[命令错误]" in out and "授权无效" in out, out
    assert "已加载获准成长候选" not in out, out
    assert "Restored grown works." in out, out
    assert before_records == records(state)
    assert before_growth == growth_state(state)

def script_flow(program, env, state, policy, bin_dir):
    state.mkdir()
    success = success_script()
    broken_script = invalid_script()
    valid = script_definition(success, "approve")
    broken = script_definition(broken_script, "broken")
    policy = json.loads(json.dumps(policy))
    policy["rules"].extend([
        {
            "proposer": {"kind": "model", "id": "agent-model"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["create_tool"],
            "implementation_version": "approve", "executor": "powershell",
            "reason": "script implementation explicitly approved",
        },
        {
            "proposer": {"kind": "user", "id": "local_cli"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["trial_tool"], "executor": "powershell",
            "reason": "script trial explicitly approved",
        },
        {
            "proposer": {"kind": "user", "id": "local_cli"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["pin", "unpin", "unload"], "executor": "powershell",
            "reason": "script persistence explicitly approved",
        },
    ])
    policy_path = state / "policy.json"
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    run_env = {
        **env, "FASTI_GOVERNED_DIR": str(state),
        "FASTI_DECISION_POLICY": str(policy_path),
        "FASTI_ENABLE_POWERSHELL": "1",
        "FASTI_POWERSHELL_PATH": powershell_runtime(bin_dir),
    }
    ids = {}

    def script(step, request, state):
        if step == 0:
            assert "ps_tool" not in tools(request)
            return call("submit_growth_application", "ps-submit",
                        submit_script(valid, "approve", "ev:script-approve"))
        if step == 1:
            receipt = json.loads(reply(request, "ps-submit"))
            assert receipt["status"] == "pending_review", receipt
            assert receipt["screening_issues"] == [], receipt
            ids["approved"] = receipt["application_id"]
            wait_growth(state, lambda apps, feedback: (
                any(app["id"] == receipt["application_id"] and app["status"] == "approved"
                    for app in apps)
                and any(item["application_id"] == receipt["application_id"]
                        and item["approved"] is True and item["status"] == "delivered"
                        for item in feedback)
            ), "approved script candidate")
            assert "ps_tool" not in tools(request)
            return answer("Script candidate approved.")
        if step == 2:
            assert message_with(request, ids["approved"], "已获批准"), request["messages"]
            assert "ps_tool" not in tools(request)
            return answer("Approval feedback acknowledged.")
        if step == 3:
            assert "ps_tool" not in tools(request)  # trial did not publish
            return call("submit_growth_application", "ps-broken-submit",
                        submit_script(broken, "broken", "ev:script-broken"))
        if step == 4:
            receipt = json.loads(reply(request, "ps-broken-submit"))
            assert receipt["status"] == "pending_review", receipt
            ids["rejected"] = receipt["application_id"]
            wait_growth(state, lambda apps, feedback: (
                any(app["id"] == receipt["application_id"] and app["status"] == "rejected"
                    for app in apps)
                and any(item["application_id"] == receipt["application_id"]
                        and item["approved"] is False and item["status"] == "delivered"
                        for item in feedback)
            ), "rejected broken script")
            return answer("Broken script candidate rejected.")
        if step == 5:
            assert message_with(request, ids["rejected"], "被退回"), request["messages"]
            assert "ps_tool" not in tools(request)
            return answer("Rejection feedback acknowledged.")
        if step == 6:
            assert "ps_tool" in tools(request)
            return call("ps_tool", "ps-call", {"n": 7})
        if step == 7:
            assert reply(request, "ps-call") == "{'value': 14}", reply(request, "ps-call")
            return answer("Script tool runs.")
        raise AssertionError(f"unexpected script flow step {step}")

    out = chat(
        program, run_env, state, script, 8,
        'Submit script growth.\n/growth-trial ps_tool {"n":4}\nSubmit broken script.\n'
        '/growth-trial ps_tool {"n":1}\n/growth-load ps_tool\nUse the script tool.\n'
        '/pin ps_tool\n/exit\n',
    )
    for expected in ("Script candidate approved.", "Broken script candidate rejected.",
                     "Script tool runs.", "已加载获准成长候选 ps_tool", "已固化工具 ps_tool"):
        assert expected in out, out
    results = [json.loads(line.split("成长候选试用结果 ", 1)[1])
               for line in out.splitlines() if "成长候选试用结果 " in line]
    assert len(results) == 2, out
    first, second = results
    assert first["application_id"] == ids["approved"], first
    assert first["implementation_version"] == "approve", first
    assert first["decision_id"] and first["record_error"] is None, first
    assert first["is_error"] is False and first["outcome_unknown"] is False, first
    assert first["error"] is None and first["result"] == {"value": 8}, first
    assert second["application_id"] == ids["rejected"], second
    assert second["implementation_version"] == "broken", second
    assert second["decision_id"] and second["decision_id"] != first["decision_id"], second
    assert second["is_error"] is True and second["outcome_unknown"] is False, second
    assert second["result"] is None and "invalid_json" in second["error"], second
    assert json.loads((state / "tools.json").read_text(encoding="utf-8")) == [valid]

    before_records = records(state)
    trials = [(id_, record, status) for id_, (record, status) in before_records.items()
              if record["proposal"]["change"]["operation"] == "trial_tool"
              and record["proposal"]["change"]["target"]["id"] == "ps_tool"]
    assert len(trials) == 2, trials
    assert all(status == "Succeeded" and record["proposal"]["proposer"] ==
               {"kind": "user", "id": "local_cli"} for _, record, status in trials), trials
    created = [(id_, record, status) for id_, (record, status) in before_records.items()
               if record["proposal"]["change"]["operation"] == "create_tool"
               and record["proposal"]["change"]["target"]["id"] == "ps_tool"]
    assert len(created) == 2, created
    assert sorted(status for _, _, status in created) == ["Denied", "Succeeded"], created
    before_growth = growth_state(state)

    wait_facts(state, [
        lambda f: f["kind"] == "tool.trial.started" and f["status"] == "started"
        and f.get("operation_id") == first["decision_id"],
        lambda f: f["kind"] == "tool.trial.ended" and f["status"] == "ok"
        and f.get("operation_id") == first["decision_id"],
        lambda f: f["kind"] == "tool.trial.fact" and f["status"] == "ok"
        and f.get("operation_id") == first["decision_id"],
        lambda f: f["kind"] == "tool.trial.ended" and f["status"] == "error"
        and f.get("operation_id") == second["decision_id"],
        lambda f: f["kind"] == "tool.trial.fact" and f["status"] == "error"
        and f.get("operation_id") == second["decision_id"],
    ])
    facts = read_facts(state)
    started = next(f for f in facts if f["kind"] == "tool.trial.started"
                   and f.get("operation_id") == first["decision_id"])
    assert started["session_id"] and started["call_id"] == "trial-ps_tool", started
    assert started["data"]["application_id"] == first["application_id"], started
    assert started["data"]["decision_id"] == first["decision_id"], started
    assert started["data"]["name"] == "ps_tool" and started["data"]["tool"] == "ps_tool", started
    assert started["data"]["executor"] == "powershell", started
    assert started["data"]["implementation_version"] == "approve", started
    assert started["data"]["digest"] == script_digest(success), started
    ended = next(f for f in facts if f["kind"] == "tool.trial.ended"
                 and f.get("operation_id") == first["decision_id"])
    assert ended["status"] == "ok" and ended.get("error") is None, ended
    assert isinstance(ended["data"]["duration_ms"], int), ended
    assert ended["data"]["outcome_unknown"] is False, ended
    assert ended["data"]["is_error"] is False, ended
    assert ended["data"]["digest"] == script_digest(success), ended
    fact = next(f for f in facts if f["kind"] == "tool.trial.fact"
                and f.get("operation_id") == first["decision_id"])
    assert fact["status"] == "ok" and fact.get("error") is None, fact
    assert fact["data"]["fact_kind"] == "tool.script.execution", fact
    assert fact["data"]["application_id"] == first["application_id"], fact
    assert fact["data"]["decision_id"] == first["decision_id"], fact
    assert fact["data"]["language"] == "powershell", fact
    assert fact["data"]["implementation_version"] == "approve", fact
    assert fact["data"]["digest"] == script_digest(success), fact
    failed = next(f for f in facts if f["kind"] == "tool.trial.ended"
                  and f.get("operation_id") == second["decision_id"])
    assert failed["status"] == "error", failed
    assert failed["data"]["outcome_unknown"] is False, failed
    assert failed["data"]["is_error"] is True, failed
    assert failed["data"]["application_id"] == second["application_id"], failed
    assert failed["data"]["digest"] == script_digest(broken_script), failed
    assert "invalid_json" in failed["error"]["message"], failed
    failed_fact = next(f for f in facts if f["kind"] == "tool.trial.fact"
                       and f.get("operation_id") == second["decision_id"])
    assert failed_fact["status"] == "error", failed_fact
    assert failed_fact["data"]["fact_kind"] == "tool.script.execution", failed_fact
    assert failed_fact["data"]["error_kind"] == "invalid_json", failed_fact
    assert failed_fact["data"]["digest"] == script_digest(broken_script), failed_fact
    assert failed_fact["data"]["application_id"] == second["application_id"], failed_fact
    assert "invalid_json" in failed_fact["error"]["message"], failed_fact

    def restored(step, request, state):
        if step == 0:
            assert "ps_tool" in tools(request)
            return call("ps_tool", "ps-restored", {"n": 9})
        assert step == 1
        assert reply(request, "ps-restored") == "{'value': 18}", reply(request, "ps-restored")
        return answer("Restored script tool works.")

    out = chat(program, run_env, state, restored, 2, "Use restored script tool.\n/exit\n")
    assert "Restored script tool works." in out, out
    assert before_records == records(state)
    assert before_growth == growth_state(state)
    assert json.loads((state / "tools.json").read_text(encoding="utf-8")) == [valid]


def script_disabled(program, env, state, policy, bin_dir):
    state.mkdir()
    marker = state / "marker"
    definition_value = script_definition(
        marker_script(marker), "approve", schema={"type": "object"})
    policy = json.loads(json.dumps(policy))
    policy["rules"].extend([
        {
            "proposer": {"kind": "model", "id": "agent-model"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["create_tool"],
            "implementation_version": "approve", "executor": "powershell",
        },
        {
            "proposer": {"kind": "user", "id": "local_cli"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["trial_tool"], "executor": "powershell",
        },
    ])
    policy_path = state / "policy.json"
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    run_env = {**env, "FASTI_GOVERNED_DIR": str(state),
               "FASTI_DECISION_POLICY": str(policy_path)}
    run_env.pop("FASTI_ENABLE_POWERSHELL", None)
    run_env.pop("FASTI_POWERSHELL_PATH", None)

    def script(step, request, state):
        if step == 0:
            assert "ps_tool" not in tools(request)
            return call("submit_growth_application", "disabled-submit",
                        submit_script(definition_value, "approve", "ev:script-disabled"))
        assert step == 1
        receipt = json.loads(reply(request, "disabled-submit"))
        assert receipt["status"] == "screening_rejected", receipt
        assert any(issue["field"] == "change.payload.executor"
                   and ("未启用" in issue["message"] or "宿主" in issue["message"])
                   for issue in receipt["screening_issues"]), receipt
        assert not marker.exists()
        return answer("Host disabled script.")

    out = chat(program, run_env, state, script, 2, "Submit script growth.\n/exit\n")
    assert "Host disabled script." in out, out
    assert not marker.exists()
    applications, feedback = growth_state(state)
    assert len(applications) == 1 and applications[0]["status"] == "screening_rejected"
    assert feedback == []
    def targeted_records():
        return [(id_, record, status) for id_, (record, status) in records(state).items()
                if record["proposal"]["change"]["target"]["id"] == "ps_tool"]
    assert targeted_records() == []
    facts = read_facts(state)
    assert not any(f["kind"].startswith("tool.trial.") or f["kind"] == "tool.script.execution"
                   for f in facts), facts

    def no_model(step, request, state):
        raise AssertionError("screened-out trial must not run a model request")

    application_id = applications[0]["id"]
    out = chat(program, run_env, state, no_model, 0,
               f'/growth-trial {application_id} {{"n":1}}\n/exit\n')
    assert "[命令错误]" in out and ("初筛" in out or "禁止试用" in out), out
    assert not marker.exists()
    facts = read_facts(state)
    assert not any(f["kind"].startswith("tool.trial.") or f["kind"] == "tool.script.execution"
                   for f in facts), facts
    assert targeted_records() == []


def script_denied(program, env, state, policy, bin_dir):
    state.mkdir()
    marker = state / "marker"
    definition_value = script_definition(
        marker_script(marker), "approve", schema={"type": "object"})
    policy = json.loads(json.dumps(policy))
    legacy = [
        {
            "proposer": {"kind": "model", "id": "agent-model"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["create_tool"], "implementation_version": "approve",
        },
        {
            "proposer": {"kind": "user", "id": "local_cli"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["trial_tool"],
        },
        {
            "proposer": {"kind": "user", "id": "local_cli"},
            "target_kind": "tool", "target_id": "ps_tool",
            "operations": ["pin", "unpin", "unload"],
        },
    ]
    quickjs = []
    for rule in legacy:
        rule = json.loads(json.dumps(rule))
        rule["executor"] = "quickjs"
        rule.pop("reason", None)
        quickjs.append(rule)
    policy["rules"].extend(legacy + quickjs)
    policy_path = state / "policy.json"
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    run_env = {
        **env, "FASTI_GOVERNED_DIR": str(state),
        "FASTI_DECISION_POLICY": str(policy_path),
        "FASTI_ENABLE_POWERSHELL": "1",
        "FASTI_POWERSHELL_PATH": powershell_runtime(bin_dir),
    }

    ids = {}

    def script(step, request, state):
        if step == 0:
            assert "ps_tool" not in tools(request)
            return call("submit_growth_application", "denied-submit",
                        submit_script(definition_value, "approve", "ev:script-denied"))
        if step == 1:
            receipt = json.loads(reply(request, "denied-submit"))
            assert receipt["status"] == "pending_review", receipt
            assert receipt["screening_issues"] == [], receipt
            ids["denied"] = receipt["application_id"]
            wait_growth(state, lambda apps, feedback: (
                any(app["id"] == receipt["application_id"] and app["status"] == "rejected"
                    for app in apps)
                and any(item["application_id"] == receipt["application_id"]
                        and item["approved"] is False and item["status"] == "delivered"
                        for item in feedback)
            ), "executor-scoped policy denial")
            assert not marker.exists()
            return answer("Legacy rules did not authorize the script.")
        if step == 2:
            assert message_with(request, ids["denied"], "被退回"), request["messages"]
            assert "ps_tool" not in tools(request)
            return answer("Script tool was not loaded.")
        assert step == 3
        assert "ps_tool" not in tools(request)
        return answer("Tool list still excludes the script.")

    out = chat(
        program, run_env, state, script, 4,
        'Submit same-name script.\n/growth-trial ps_tool {"n":1}\n'
        '/growth-load ps_tool\nVerify tool list.\n/exit\n',
    )
    assert "Legacy rules did not authorize the script." in out, out
    assert "Script tool was not loaded." in out, out
    assert "成长候选试用结果" not in out, out
    assert "[命令错误]" in out and "拒绝" in out, out
    assert "找不到工具 ps_tool 已获准的成长候选" in out or "尚未获准" in out, out
    assert not marker.exists()
    applications, feedback = growth_state(state)
    assert len(applications) == 1 and applications[0]["status"] == "rejected"
    assert applications[0]["review"]["approved"] is False
    targeted = [(id_, record, status) for id_, (record, status) in records(state).items()
                if record["proposal"]["change"]["target"]["id"] == "ps_tool"]
    assert targeted, targeted
    assert all(status == "Denied" for _, _, status in targeted), targeted
    assert {record["proposal"]["change"]["operation"]
            for _, record, _ in targeted} >= {"create_tool", "trial_tool"}
    facts = read_facts(state)
    assert not any(f["kind"].startswith("tool.trial.") or f["kind"] == "tool.script.execution"
                   for f in facts), facts
    assert not any(f["kind"].startswith("execution.")
                   and f.get("data", {}).get("target") == "ps_tool" for f in facts), facts
    tools_path = state / "tools.json"
    assert not tools_path.exists() or "ps_tool" not in tools_path.read_text(encoding="utf-8")


def main():
    bin_dir = Path(sys.argv[1]).resolve()
    program = bin_dir / "examples" / ("interactive_agent.exe" if os.name == "nt" else "interactive_agent")
    with TemporaryDirectory(prefix="ft-") as temp:
        state = Path(temp)
        policy = json.loads((REPO / "examples/interactive_agent/policy.example.json").read_text(encoding="utf-8"))
        policy["rules"].append({
            "proposer": {"kind": "model", "id": "agent-model"}, "target_kind": "tool",
            "target_id": "ephemeral", "operations": ["create_tool"],
        })
        policy_path = state / "policy.json"
        policy_path.write_text(json.dumps(policy), encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith("FASTI_")}
        env.update(
            FASTI_SERVICE_BIN_DIR=str(bin_dir), FASTI_GOVERNED_DIR=temp,
            FASTI_DECISION_POLICY=str(policy_path), FASTI_PERSIST_SESSION="1",
            FASTI_MODEL="fixture", FASTI_API_KEY=API_KEY,
        )
        out = chat(program, env, state, phase_one, 7, f"{MEMORY}\n/pin scale\nConfirm pin.\n/exit\n")
        assert "已固化工具 scale" in out, out
        saved = json.loads((state / "tools.json").read_text(encoding="utf-8"))
        assert saved == [definition(3)], saved
        execution_path = state / "execution.json"
        first = json.loads(execution_path.read_text(encoding="utf-8"))
        assert first["generation"] == 1
        before = records(state)
        assert len(before) == 5 and all(status == "Succeeded" for _, status in before.values())

        out = chat(program, env, state, phase_two, 4,
                   "Use the restored context and tool.\n/unpin scale\n/pin scale\n/unload scale\nContinue.\n/exit\n")
        for message in ("Recovered blue lantern.", "Ordinary dialogue continues.",
                        "已取消固化工具 scale", "已固化工具 scale", "已从当前会话卸载工具 scale"):
            assert message in out, out
        after = records(state)
        assert before.items() <= after.items()
        activations = [r for r, status in after.values()
                       if r["proposal"]["change"]["operation"] == "activate_instance"]
        assert len(activations) == 1
        second = json.loads(execution_path.read_text(encoding="utf-8"))
        assert (second["identity"], second["version"], second["generation"]) == (
            first["identity"], first["version"], first["generation"])
        assert second["active_pid"] != first["active_pid"]

        # Only the executor is unavailable. The real observer and decision binaries still start.
        partial_bin_dir = state / "without-executor"
        partial_bin_dir.mkdir()
        suffix = ".exe" if os.name == "nt" else ""
        for name in ("fasti-observer", "fasti-decision"):
            binary = name + suffix
            shutil.copy2(bin_dir / binary, partial_bin_dir / binary)
        previous_fact_id = max(f["id"] for f in read_facts(state))
        out = chat(program, {**env, "FASTI_SERVICE_BIN_DIR": str(partial_bin_dir)},
                   state, unavailable, 3, "Try while execution is unavailable.\n/exit\n")
        assert "Existing tools still work." in out, out
        assert after == records(state)
        facts = [f for f in read_facts(state) if f["id"] > previous_fact_id]
        failures = [f for f in facts if f["kind"] == "runtime.governance.start_failed"]
        assert len(failures) == 1, facts
        failure = failures[0]
        assert failure["data"]["service"] == "fasti-executor" and failure["status"] == "error"
        assert failure["error"]["message"]
        run = next(f for f in facts if f["kind"] == "run.started" and f["id"] > failure["id"])
        assert any(f["kind"] == "run.ended" and f["run_id"] == run["run_id"]
                   and f["status"] == "completed" for f in facts), facts
        assert any(f["kind"] == "tool.call.committed" and f["run_id"] == run["run_id"]
                   and f["call_id"] == "still-scale" for f in facts), facts
        for path in (state / "facts" / "facts.jsonl", state / "session.jsonl", state / "decisions.sqlite"):
            assert API_KEY.encode() not in path.read_bytes()
        evidence_run(program, env, state / "repair", policy, allow_repair=True)
        evidence_run(program, env, state / "denial", policy, allow_repair=False)
        recovery_replacement(program, env, state / "module-allowed", policy, approve=True)
        recovery_replacement(program, env, state / "module-denied", policy, approve=False)
        growth_flow(program, env, state / "growth", policy)
        script_flow(program, env, state / "script-allowed", policy, bin_dir)
        script_disabled(program, env, state / "script-disabled", policy, bin_dir)
        script_denied(program, env, state / "script-denied", policy, bin_dir)
    print("Governed recovery: retry counts, approval, denial, observations and restart passed.")
    print("Evidence repair: genuine failure, approval, retry, duplicate rejection and policy denial passed.")
    print("Governed interactive runtime: creation, update, restart, denial and degraded dialogue passed.")
    print("Growth applications: rejection, appeal, approval, loading, restart and feedback passed.")
    print("Script executor: trusted config, explicit executor policy, trial observation, publication and restart passed.")


if __name__ == "__main__":
    main()
