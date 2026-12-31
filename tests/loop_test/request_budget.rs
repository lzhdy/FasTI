use super::{final_reply, output_usage, ScriptedModel};
use fasthi_loop::*;
use std::cell::RefCell;
use std::rc::Rc;

const BUDGET: RequestBudget = RequestBudget {
    context_window: 4_000,
    output_reserve: 200,
};
const LARGE: usize = 5_000;

#[derive(Clone, Copy)]
enum Added {
    Nothing,
    Tool,
    System,
    Temporary,
    FixedOverflow,
}

struct ToolDescription(String);
impl Tool for ToolDescription {
    fn name(&self) -> &str {
        "budget_probe"
    }
    fn description(&self) -> &str {
        &self.0
    }
    fn run(&self, _: &str, _: &ToolCtx) -> Result<ToolOutput, String> {
        panic!("this tool is only advertised")
    }
}

struct AddConfig(Added);
#[async_trait::async_trait(?Send)]
impl TurnHooks for AddConfig {
    async fn prepare_request(&mut self, info: &RequestInfo) -> Option<HookUpdate> {
        if info.turn != 2 {
            return None;
        }
        let mut update = HookUpdate::default();
        match self.0 {
            Added::Tool => {
                let mut registry = Registry::new();
                registry.register(Box::new(ToolDescription("x".repeat(LARGE))));
                update.tools = Some(registry);
            }
            Added::System => update.system = Some("y".repeat(LARGE)),
            Added::FixedOverflow => update.system = Some("y".repeat(20_000)),
            _ => return None,
        }
        Some(update)
    }
}

struct AddMessage;
#[async_trait::async_trait(?Send)]
impl TurnHooks for AddMessage {
    async fn transform_messages(
        &mut self,
        phase: MessagePhase,
        messages: &[Msg],
        _: &CancelToken,
    ) -> Option<Vec<Msg>> {
        if phase != MessagePhase::BeforeRequest
            || !messages
                .iter()
                .any(|msg| matches!(msg, Msg::User(text) if text == "next"))
        {
            return None;
        }
        let mut messages = messages.to_vec();
        messages.push(Msg::Context(format!("temporary:{}", "z".repeat(LARGE))));
        Some(messages)
    }
}

#[derive(Debug, Default)]
struct Trace {
    compactions: Vec<(u64, bool, Option<String>)>,
    usage: Vec<(u64, u64)>,
}
struct Observe(Rc<RefCell<Trace>>);
impl LoopSink for Observe {
    fn on_compaction(
        &mut self,
        turn: u64,
        _: u64,
        _: &str,
        committed: bool,
        _: bool,
        error: Option<String>,
    ) {
        self.0
            .borrow_mut()
            .compactions
            .push((turn, committed, error));
    }
    fn on_compaction_usage(&mut self, turn: u64, _: u64, _: &str, usage: &Usage) {
        self.0.borrow_mut().usage.push((turn, usage.output_tokens));
    }
}

fn setup(change: Added, summary: ScriptedModel) -> (Agent, ScriptedModel, Rc<RefCell<Trace>>) {
    let main = ScriptedModel::new(vec![
        Ok(final_reply("history saved")),
        Ok(final_reply("continued")),
    ])
    .with_usages(vec![
        Some(Usage {
            input_tokens: 40,
            output_tokens: 9,
            ..Usage::default()
        }),
        Some(output_usage(3)),
    ]);
    let trace = Rc::new(RefCell::new(Trace::default()));
    let mut agent = Agent::new(Box::new(main.clone()))
        .system("base")
        .request_budget(BUDGET)
        .compactor(Box::new(ModelCompactor::new(Box::new(summary))))
        .add_turn_hooks(Box::new(AddConfig(change)))
        .loop_sink(Box::new(Observe(trace.clone())));
    if matches!(change, Added::Temporary) {
        agent = agent.add_turn_hooks(Box::new(AddMessage));
    }
    (agent, main, trace)
}

async fn history(agent: &mut Agent) {
    assert_eq!(
        agent.run("old:".to_owned() + &"a".repeat(12_000)).await,
        RunOutcome::Completed
    );
    assert!(agent
        .session
        .history()
        .records()
        .iter()
        .any(|r| matches!(&r.event, Event::ModelUsage { usage, .. } if usage.input_tokens == 40)));
}

#[tokio::test]
async fn actual_request_can_overflow_only_after_tool_prompt_or_temporary_content_changes() {
    for change in [Added::Tool, Added::System, Added::Temporary] {
        let summary = ScriptedModel::new(vec![Ok(final_reply("compact history"))])
            .with_usages(vec![Some(output_usage(5))]);
        let (mut agent, main, trace) = setup(change, summary.clone());
        history(&mut agent).await;
        let records = agent.session.history().records().to_vec();
        assert_eq!(agent.run("next").await, RunOutcome::Completed);
        assert_eq!(summary.calls(), 1);
        let seen = main.seen.borrow();
        assert_eq!(seen.len(), 2);
        let sent = &seen[1];
        assert!(BUDGET.estimate(sent).total() <= BUDGET.context_window);
        assert!(sent
            .messages
            .iter()
            .any(|msg| matches!(msg, Msg::Summary(text) if text == "compact history")));
        // Restore just the original history in place of its summary. Updated
        // config and temporary messages alone pushed this request over.
        let mut uncompacted = sent.clone();
        uncompacted.messages.splice(
            0..1,
            seen[0].messages.clone().into_iter().chain([Msg::Assistant {
                text: Some("history saved".into()),
                calls: vec![],
                reasoning: vec![],
            }]),
        );
        assert!(BUDGET.estimate(&uncompacted).total() > BUDGET.context_window);
        assert_eq!(&agent.session.history().records()[..records.len()], records);
        assert_eq!(
            sent.messages
                .iter()
                .filter(|msg| matches!(msg, Msg::Context(value) if value.starts_with("temporary:")))
                .count(),
            usize::from(matches!(change, Added::Temporary))
        );
        assert!(!agent.session.history().records().iter().any(|r| matches!(&r.event,Event::InjectedContext {text,..} if text.starts_with("temporary:"))));
        assert_eq!(trace.borrow().compactions, [(2, true, None)]);
        assert_eq!(trace.borrow().usage, [(2, 5)]);
    }
}

#[tokio::test]
async fn budget_accepts_fit_and_stops_after_fixed_overflow_summary_failure_or_still_too_long() {
    for (change, summary_steps, expected, attempts, committed) in [
        (Added::Nothing, vec![], None, 0, false),
        (Added::FixedOverflow, vec![], Some("固定"), 0, false),
        (
            Added::Tool,
            vec![Err(ModelError::new(ErrorCode::Server, "summary refused"))],
            Some("summary refused"),
            1,
            false,
        ),
        (
            Added::System,
            vec![Ok(final_reply(&"large summary ".repeat(1_300)))],
            Some("重建后的请求仍超限"),
            1,
            true,
        ),
    ] {
        let summary = ScriptedModel::new(summary_steps);
        let (mut agent, main, trace) = setup(change, summary.clone());
        history(&mut agent).await;
        let outcome = agent.run("next").await;
        if let Some(message) = expected {
            assert!(
                matches!(&outcome, RunOutcome::Failed {code:ErrorCode::ContextTooLong, message: actual} if actual.contains(message)),
                "{outcome:?}"
            );
            assert_eq!(main.calls(), 1);
        } else {
            assert_eq!(outcome, RunOutcome::Completed);
            assert_eq!(main.calls(), 2);
            assert!(BUDGET.estimate(&main.seen.borrow()[1]).total() <= BUDGET.context_window);
        }
        assert_eq!(summary.calls(), attempts);
        assert_eq!(trace.borrow().compactions.len(), attempts);
        assert_eq!(
            agent
                .session
                .history()
                .records()
                .iter()
                .any(|r| matches!(r.event, Event::Compaction { .. })),
            committed
        );
    }
}

#[tokio::test]
async fn threshold_budget_estimate_fit_still_compacts_after_provider_overflow() {
    let main = ScriptedModel::new(vec![
        Ok(final_reply("history saved")),
        Err(ModelError::new(
            ErrorCode::ContextTooLong,
            "context length exceeded",
        )),
        Ok(final_reply("continued")),
    ]);
    let summary = ScriptedModel::new(vec![Ok(final_reply("compact history"))])
        .with_usages(vec![Some(output_usage(5))]);
    let trace = Rc::new(RefCell::new(Trace::default()));
    let mut agent = Agent::new(Box::new(main.clone()))
        .system("base")
        .compactor(Box::new(
            ModelCompactor::new(Box::new(summary.clone()))
                .with_threshold(Some(BUDGET.context_window), BUDGET.output_reserve),
        ))
        .loop_sink(Box::new(Observe(trace.clone())));

    assert_eq!(agent.run("old task").await, RunOutcome::Completed);
    assert_eq!(agent.run("next").await, RunOutcome::Completed);

    let seen = main.seen.borrow();
    assert_eq!(seen.len(), 3);
    assert!(
        BUDGET.estimate(&seen[1]).total() <= BUDGET.context_window,
        "请求估算未超预算，应由模型错误触发反应式压缩"
    );
    assert_eq!(summary.calls(), 1, "模型实际报超长后应压缩一次");
    assert!(seen[2]
        .messages
        .iter()
        .any(|msg| matches!(msg, Msg::Summary(text) if text == "compact history")));
    assert!(BUDGET.estimate(&seen[2]).total() <= BUDGET.context_window);
    assert_eq!(trace.borrow().compactions, [(2, true, None)]);
    assert_eq!(trace.borrow().usage, [(2, 5)]);
}
