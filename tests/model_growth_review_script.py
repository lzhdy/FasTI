"""Model-reviewed PowerShell candidate through the real governed runtime."""
import ast
import json
import os
import secrets
import sys
import traceback
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from governed_runtime import (
    API_KEY,
    REPO,
    answer,
    call,
    chat,
    growth_state,
    powershell_runtime,
    read_facts,
    records,
    reply,
    script_definition,
    submit_script,
    success_script,
    invalid_script,
    tools,
    wait_growth,
)


def exercise_script_model_review(bin_dir):
    program = bin_dir / "examples" / ("interactive_agent.exe" if os.name == "nt" else "interactive_agent")
    interpreter = powershell_runtime(bin_dir)
    assert Path(interpreter).is_file(), interpreter
    key = secrets.token_hex(24)
    seen = []
    errors = []

    good = script_definition(success_script(), "v1", name="ps_review_good")
    broken = script_definition(invalid_script(), "v1", name="ps_review_broken")
    denied = script_definition(success_script(), "v1", name="ps_review_denied")
    definitions = {item["name"]: item for item in (good, broken, denied)}

    def evaluate(request):
        assert request["model"] == "separate-review-fixture"
        assert not request.get("tools")
        body = json.loads(request["messages"][1]["content"])
        app = body["application"]
        name = app["change"]["target"]["id"]
        assert app["change"]["payload"] == definitions[name]
        assert app["change"]["payload"]["executor"] == "powershell"
        assert body["implementation_digest"].startswith("sha256:")
        seen.append((name, body["trial"] is not None))
        trial = body["trial"]
        facts = body["verified_evidence"]
        if trial is None:
            assert facts == []
            return {"action": "request_trial", "input": {"n": 3}}

        assert name in ("ps_review_good", "ps_review_broken")
        assert trial["input"] == {"n": 3}
        ended = next(entry for entry in facts if entry["fact"]["kind"] == "tool.trial.ended")
        for entry in facts:
            fact = entry["fact"]
            assert fact["operation_id"] == trial["decision_id"]
            assert fact["data"]["application_id"] == body["application_id"]
            assert fact["data"]["digest"] == body["implementation_digest"]
            assert entry["id"] == f"fact:{fact['id']}"
        if name == "ps_review_good":
            assert trial["outcome"] == ended["fact"]["status"] == "ok"
            assert json.loads(trial["output"]) == {"value": 6}
            return {
                "action": "approve",
                "reason": "The exact PowerShell snapshot returned value 6.",
                "evidence_ids": [ended["id"]],
            }
        assert trial["outcome"] == ended["fact"]["status"] == "error"
        return {
            "action": "reject",
            "reason": "The exact PowerShell snapshot failed its protocol response.",
            "evidence_ids": [ended["id"]],
        }

    class Reviewer(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            try:
                assert self.path == "/v1/chat/completions"
                assert self.headers.get("Authorization") == f"Bearer {key}"
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                decision = evaluate(request)
                frames = [
                    {"choices": [{"delta": {"role": "assistant", "content": json.dumps(decision)}, "finish_reason": None}]},
                    {"choices": [{"delta": {}, "finish_reason": "stop"}]},
                ]
                stream = ("".join(f"data: {json.dumps(frame)}\n\n" for frame in frames) + "data: [DONE]\n\n").encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(stream)))
                self.end_headers()
                self.wfile.write(stream)
            except Exception:
                errors.append(traceback.format_exc())
                self.send_error(400)

    policy = json.loads((REPO / "examples/interactive_agent/policy.example.json").read_text(encoding="utf-8"))
    for name in definitions:
        policy["rules"].append({
            "proposer": {"kind": "model", "id": "agent-model"},
            "target_kind": "tool", "target_id": name, "operations": ["create_tool"],
            "implementation_version": "v1", "executor": "powershell",
        })
    for name in ("ps_review_good", "ps_review_broken"):
        policy["rules"].append({
            "proposer": {"kind": "system", "id": "growth_review"},
            "target_kind": "tool", "target_id": name, "operations": ["trial_tool"],
            "executor": "powershell",
        })

    phase = "submit_good"
    polls = 0

    def agent(step, request, state):
        nonlocal phase, polls
        available = tools(request)
        assert not available.intersection(("ps_review_broken", "ps_review_denied"))
        if phase == "submit_good":
            assert "ps_review_good" not in available
            phase = "await_good"
            return call(
                "submit_growth_application", "submit-ps-good",
                submit_script(good, "v1", "fact:999999"),
            )
        if phase == "await_good":
            receipt = json.loads(reply(request, "submit-ps-good"))
            assert receipt["status"] == "pending_review" and receipt["screening_issues"] == []
            if "ps_review_good" not in available:
                wait_growth(state, lambda apps, _: bool(apps) and apps[0]["status"] == "approved", "PowerShell approval")
            if "ps_review_good" in available:
                phase = "call_good"
                return call("ps_review_good", "call-ps-good", {"n": 3})
            polls += 1
            if polls > 10:
                raise AssertionError("approved PowerShell candidate was not published at a step boundary")
            return call("growth_candidates", f"ps-review-poll-{polls}", {})
        if phase == "call_good":
            assert ast.literal_eval(reply(request, "call-ps-good")) == {"value": 6}
            phase = "submit_broken"
            return call(
                "submit_growth_application", "submit-ps-broken",
                submit_script(broken, "v1", "fact:999999"),
            )
        if phase == "submit_broken":
            phase = "submit_denied"
            return call(
                "submit_growth_application", "submit-ps-denied",
                submit_script(denied, "v1", "fact:999999"),
            )
        if phase == "submit_denied":
            wait_growth(
                state,
                lambda apps, _: len(apps) == 3
                and [app["status"] for app in apps] == ["approved", "rejected", "rejected"],
                "PowerShell failure and denial",
            )
            phase = "finish"
            return call("growth_candidates", "ps-review-final-candidates", {})
        assert phase == "finish"
        assert "ps_review_good" in available
        phase = "done"
        return answer("The reviewed PowerShell tool works.")

    with TemporaryDirectory(prefix="ft-ps-model-review-") as temp, HTTPServer(("127.0.0.1", 0), Reviewer) as server:
        state = Path(temp)
        policy_path = state / "policy.json"
        policy_path.write_text(json.dumps(policy), encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith("FASTI_")}
        env.update(
            FASTI_SERVICE_BIN_DIR=str(bin_dir), FASTI_GOVERNED_DIR=temp,
            FASTI_DECISION_POLICY=str(policy_path), FASTI_PERSIST_SESSION="1",
            FASTI_MODEL="fixture", FASTI_API_KEY=API_KEY, FASTI_MODEL_GROWTH_REVIEW="1",
            FASTI_GROWTH_REVIEW_MODEL="separate-review-fixture", FASTI_GROWTH_REVIEW_API_KEY=key,
            FASTI_GROWTH_REVIEW_BASE_URL=f"http://127.0.0.1:{server.server_port}/v1",
            FASTI_ENABLE_POWERSHELL="1", FASTI_POWERSHELL_PATH=interpreter,
        )
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            try:
                output = chat(
                    program, env, state, agent, 16,
                    "reviewed-powershell-marker\n"
                    "/growth-load ps_review_broken\n"
                    "/growth-load ps_review_denied\n"
                    "/exit\n",
                    exact_steps=False,
                )
            except Exception:
                print("Reviewer errors:", *errors, sep="\n", file=sys.stderr)
                raise
        finally:
            server.shutdown()
            thread.join()

        assert not errors, "\n".join(errors)
        assert phase == "done"
        assert key not in output
        assert "The reviewed PowerShell tool works." in output
        assert output.count("找不到工具 ps_review_") == 2, output
        assert [(name, tried) for name, tried in seen] == [
            ("ps_review_good", False), ("ps_review_good", True),
            ("ps_review_broken", False), ("ps_review_broken", True),
            ("ps_review_denied", False),
        ], seen

        applications, feedback = growth_state(state)
        decisions = records(state)
        facts = read_facts(state)
        assert [app["status"] for app in applications] == ["approved", "rejected", "rejected"]
        assert "failed its protocol response" in applications[1]["review"]["reason"], applications[1]["review"]
        assert "候选试用未获授权" in applications[2]["review"]["reason"]
        assert len(feedback) == 3
        for app, event in zip(applications, feedback):
            review = app["review"]
            assert review["decision_id"] == event["decision_id"]
            assert review["evidence_ids"] == event["evidence_ids"]
            decision, status = decisions[event["decision_id"]]
            assert status == ("Succeeded" if event["approved"] else "Denied")
            assert decision["proposal"]["references"]["evidence_ids"] == event["evidence_ids"]

        started = {
            fact["data"]["application_id"]
            for fact in facts
            if fact["kind"] == "tool.trial.started"
        }
        assert started == {applications[0]["id"], applications[1]["id"]}
        publishes = [
            fact for fact in facts
            if fact["kind"] == "tool.lifecycle.publish"
            and fact["data"]["name"] in definitions
        ]
        assert len(publishes) == 1 and publishes[0]["data"]["name"] == "ps_review_good"
        for file in (state / "decisions.sqlite", state / "session.jsonl", state / "facts" / "facts.jsonl"):
            assert key.encode() not in file.read_bytes()

    print("PowerShell model review: submit, independent review, authorized trial, observation, approval, publication, call, failure, denial and unapproved-load rejection passed.")


if __name__ == "__main__":
    exercise_script_model_review(Path(sys.argv[1]).resolve())
