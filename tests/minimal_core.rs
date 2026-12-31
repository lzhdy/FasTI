//! 仅使用 L0–L2 的公开接口，运行 cargo test --no-default-features --test minimal_core。

#[path = "support/memory_session.rs"]
mod memory_session;

use fasthi_loop::contracts::{
    CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg, Tool,
    ToolCall, ToolCtx, ToolOutput,
};
use fasthi_loop::{Agent, RunOutcome, Turn};
use futures_util::stream;
use memory_session::MemorySession;

/// 无状态的本地模型。每次从上一条回答取出已有路线，追加用户指定或工具推荐的城市。
struct RouteModel;

impl Model for RouteModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let mut events = vec![ModelEvent::Start];
        let reason = match request.messages.last().unwrap() {
            Msg::User(input) if input == "推荐下一站" => {
                assert!(request.tools.iter().any(|tool| tool.name == "next_stop"));
                let call = ToolCall {
                    id: "stop-1".into(),
                    name: "next_stop".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                };
                events.push(ModelEvent::ToolCallStart {
                    index: 0,
                    id: Some(call.id.clone()),
                    name: Some(call.name.clone()),
                });
                events.push(ModelEvent::ToolCallEnd { index: 0, call });
                DoneReason::ToolUse
            }
            message => {
                let city = match message {
                    Msg::User(city) => city.clone(),
                    Msg::Tool {
                        call_id,
                        content,
                        is_error: false,
                    } if call_id == "stop-1" => serde_json::from_str::<serde_json::Value>(content)
                        .unwrap()["data"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    _ => panic!("期待城市或对应的工具结果，收到 {message:?}"),
                };
                let previous = request.messages.iter().rev().find_map(|m| match m {
                    Msg::Assistant { text, .. } => text.as_deref(),
                    _ => None,
                });
                let content = match previous {
                    Some(route) => format!("{route} → {city}"),
                    None => city.clone(),
                };
                events.push(ModelEvent::TextStart { index: 0 });
                events.push(ModelEvent::TextEnd { index: 0, content });
                DoneReason::Stop
            }
        };
        events.push(ModelEvent::Done {
            reason,
            usage: None,
            replay: vec![],
        });
        Ok(Box::pin(stream::iter(events)))
    }
}

struct NextStop(&'static str);

impl Tool for NextStop {
    fn name(&self) -> &str {
        "next_stop"
    }

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok(self.0))
    }
}

fn last_reply(state: &MemorySession) -> &str {
    match state.messages.last() {
        Some(Msg::Assistant {
            text: Some(text), ..
        }) => text,
        other => panic!("期待最终回答，收到 {other:?}"),
    }
}

#[tokio::test]
async fn conversation_keeps_history_without_tools() {
    let mut agent = Agent::with_session(Box::new(RouteModel), MemorySession::default());
    for city in ["杭州", "苏州", "南京"] {
        assert_eq!(agent.run(city).await, RunOutcome::Completed);
    }
    let state = agent.session.state();
    assert_eq!(last_reply(state), "杭州 → 苏州 → 南京");
    assert_eq!(state.messages.len(), 6);
    assert!(state.inbox.unsettled().is_empty());
}

#[tokio::test]
async fn model_uses_the_injected_tool_result() {
    let mut agent = Agent::with_session(Box::new(RouteModel), MemorySession::default())
        .tool(Box::new(NextStop("绍兴")));
    assert_eq!(agent.run("杭州").await, RunOutcome::Completed);
    assert_eq!(agent.run("推荐下一站").await, RunOutcome::Completed);

    let state = agent.session.state();
    assert_eq!(last_reply(state), "杭州 → 绍兴");
    assert!(matches!(
        state.messages.as_slice(),
        [_, _, Msg::User(_), Msg::Assistant { calls, .. }, Msg::Tool { call_id, .. }, _]
            if calls.len() == 1 && calls[0].id == *call_id
    ));
}

#[tokio::test]
async fn two_agents_continue_independently_from_a_settled_session() {
    let mut original = Agent::with_session(Box::new(RouteModel), MemorySession::default());
    assert_eq!(original.run("杭州").await, RunOutcome::Completed);
    let snapshot = original.session.state().clone();
    assert!(snapshot.inbox.unsettled().is_empty());

    // 只复制已结算的会话状态，每个 Agent 自行装配模型。
    let mut east = Agent::with_session(Box::new(RouteModel), snapshot.clone());
    let mut west = Agent::with_session(Box::new(RouteModel), snapshot.clone());

    // 两份独立的收件箱可以各自使用相同的请求键。
    let east_input = Turn::new("宁波").request_id("next");
    assert_eq!(east.run(east_input).await, RunOutcome::Completed);
    let east_state = east.session.state().clone();
    assert_eq!(last_reply(&east_state), "杭州 → 宁波");
    assert_eq!(west.session.state(), &snapshot);

    let west_input = Turn::new("黄山").request_id("next");
    assert_eq!(west.run(west_input).await, RunOutcome::Completed);
    assert_eq!(last_reply(west.session.state()), "杭州 → 黄山");
    assert_eq!(east.session.state(), &east_state);
    assert_eq!(original.session.state(), &snapshot);

    for state in [east.session.state(), west.session.state()] {
        assert!(state.messages.starts_with(&snapshot.messages));
        assert_eq!(state.messages.len(), snapshot.messages.len() + 2);
        assert_eq!(
            state.inbox.submissions.len(),
            snapshot.inbox.submissions.len() + 1
        );
        assert!(state.inbox.unsettled().is_empty());
    }
}
