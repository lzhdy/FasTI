//! SQLite 构造入口在装配层接入会话。循环本身只接收账本。
use crate::agent::Agent;
use crate::contracts::{Event, Record};
use crate::ledger::Ledger;
use crate::session::SessionJournal;
use crate::sqlite_store::SqliteStore;
use std::io;

struct SqliteJournal(SqliteStore);

impl SessionJournal for SqliteJournal {
    type Error = io::Error;
    fn commit_batch(&mut self, next_seq: u64, events: Vec<Event>) -> io::Result<Vec<Record>> {
        self.0
            .commit_batch(next_seq, events)
            .map_err(io::Error::other)
    }
}

impl Agent {
    /// 使用 SQLite 作为 Agent 的权威事件与收件箱事务后端；内存 Ledger 只做缓存。
    pub fn sqlite_journal(
        self,
        path: impl AsRef<std::path::Path>,
        run_id: impl Into<String>,
    ) -> std::io::Result<Self> {
        self.ensure_journal_unset()?;
        let store = SqliteStore::open(path).map_err(io::Error::other)?;
        let (store, records) = store
            .enable_agent_journal(run_id)
            .map_err(io::Error::other)?;
        Ok(self.attach_session(Ledger::from_validated_journal(
            SqliteJournal(store),
            records,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{
        CancelToken, ErrorCode, Model, ModelRequest, SettleOutcome, StepCheckpoint,
        StepCheckpointPhase,
    };
    use crate::{DoneReason, ModelError, ModelEvent, ModelStream, NoSleep};
    use crate::{RunOutcome, Turn};
    use futures_util::stream::StreamExt;

    struct UnusedModel;

    impl Model for UnusedModel {
        fn stream<'a>(
            &'a self,
            _request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            unreachable!("账本在提交用户输入前失败，不应调用模型")
        }
    }

    struct OneReply;

    impl Model for OneReply {
        fn stream<'a>(
            &'a self,
            _request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            Ok(futures_util::stream::iter(vec![
                ModelEvent::TextStart { index: 0 },
                ModelEvent::TextDelta {
                    index: 0,
                    delta: "已完成".into(),
                },
                ModelEvent::TextEnd {
                    index: 0,
                    content: "已完成".into(),
                },
                ModelEvent::Done {
                    reason: DoneReason::Stop,
                    usage: None,
                    replay: vec![],
                },
            ])
            .boxed_local())
        }
    }

    fn temp_sqlite_db(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("fasthi_{tag}_{}_{nanos}.db", std::process::id()))
    }

    #[test]
    fn mainline_a1_a3_sqlite_transaction_rolls_back_all_agent_objects() {
        let path = temp_sqlite_db("rollback");
        let mut agent = Agent::new(Box::new(UnusedModel))
            .sqlite_journal(&path, "rollback-run")
            .unwrap();
        let mut store = SqliteStore::open(&path).unwrap();
        store.inject_agent_submission_failure().unwrap();

        let error = agent
            .enqueue(Turn::new("不会提交").request_id("rollback-1"))
            .expect_err("触发器失败必须让整笔 Agent 事务失败");
        assert!(error
            .to_string()
            .contains("injected agent submission failure"));
        assert!(agent.session.history().records().is_empty());
        assert!(agent.inbox_projection().submissions.is_empty());
        assert!(agent.inbox_projection().turn.is_empty());

        let mut store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.agent_table_count("entries").unwrap(), 0);
        assert_eq!(store.agent_table_count("submissions").unwrap(), 0);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        store.clear_agent_failure_injection().unwrap();

        let id = agent
            .enqueue(Turn::new("重试提交").request_id("rollback-2"))
            .unwrap();
        assert_eq!(id, 0);
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.agent_table_count("entries").unwrap(), 1);
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 1);
        assert!(store.agent_table_count("meta").unwrap() >= 4);
    }

    #[tokio::test]
    async fn mainline_a1_a3_sqlite_agent_reopens_completed_inbox() {
        let path = temp_sqlite_db("reopen");
        let record_count;
        let request_id;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "run-1")
                .unwrap();
            assert_eq!(agent.run("持久化一轮").await, RunOutcome::Completed);
            record_count = agent.session.history().records().len();
            assert!(record_count >= 8);
            assert!(agent.inbox_projection().turn.is_empty());
            assert_eq!(agent.inbox_projection().submissions.len(), 1);
            request_id = agent
                .inbox_projection()
                .submissions
                .values()
                .next()
                .unwrap()
                .request_id
                .clone();
        }

        let mut reopened = Agent::new(Box::new(UnusedModel))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "run-2")
            .unwrap();
        assert_eq!(reopened.session.history().records().len(), record_count);
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert!(reopened.inbox_projection().turn.is_empty());
        let submission = reopened
            .inbox_projection()
            .submissions
            .values()
            .next()
            .expect("重开后保留提交")
            .clone();
        assert_eq!(
            submission.status,
            crate::inbox_flow::FlowStatus::Settled(SettleOutcome::Answered)
        );
        let repeated = reopened
            .enqueue(Turn::new("同键重试").request_id(request_id))
            .unwrap();
        assert_eq!(repeated, submission.id);
        assert_eq!(reopened.session.history().records().len(), record_count);

        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(
            store.agent_table_count("entries").unwrap(),
            record_count as u64
        );
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        assert!(store.agent_table_count("meta").unwrap() >= 4);
    }

    #[tokio::test]
    async fn mainline_a4_derived_step_checkpoint_commits_with_inbox_relations_and_meta() {
        let path = temp_sqlite_db("a4-checkpoint");
        let record_count;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "a4-run-1")
                .unwrap();
            agent
                .enqueue(Turn::new("检查点一轮").request_id("a4-1"))
                .unwrap();
            assert_eq!(agent.run_pending().await, RunOutcome::Completed);
            record_count = agent.session.history().records().len();
            assert_eq!(
                agent.session.history().last_step_checkpoint(),
                Some(StepCheckpoint {
                    turn: 1,
                    step: 1,
                    phase: StepCheckpointPhase::Closed,
                })
            );
            assert_eq!(agent.inbox_projection().turn.len(), 0);
            assert_eq!(agent.inbox_projection().submissions.len(), 1);
            let store = SqliteStore::open(&path).unwrap();
            assert_eq!(
                store.agent_table_count("entries").unwrap(),
                record_count as u64
            );
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 0);
            let run = store.agent_run_state().unwrap();
            assert_eq!(run.turn, 1);
            assert_eq!(run.step, 1);
            assert_eq!(run.phase, crate::session::Phase::Idle);
        }

        let mut reopened = Agent::new(Box::new(UnusedModel))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "a4-run-2")
            .unwrap();
        assert_eq!(
            reopened.session.history().last_step_checkpoint(),
            Some(StepCheckpoint {
                turn: 1,
                step: 1,
                phase: StepCheckpointPhase::Closed,
            })
        );
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert_eq!(reopened.session.history().records().len(), record_count);
        assert_eq!(reopened.inbox_projection().turn.len(), 0);
        assert_eq!(reopened.inbox_projection().submissions.len(), 1);
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(
            store.agent_table_count("entries").unwrap(),
            record_count as u64
        );
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        let run = store.agent_run_state().unwrap();
        assert_eq!(run.turn, 1);
        assert_eq!(run.step, 1);
        assert_eq!(run.phase, crate::session::Phase::Idle);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn mainline_a4_derived_submission_failure_rolls_back_checkpoint_and_entries() {
        let path = temp_sqlite_db("a4-submission-rollback");
        let baseline_entries;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "a4-submission-failed")
                .unwrap();
            agent
                .enqueue(Turn::new("失败后重试").request_id("a4-s1"))
                .unwrap();
            baseline_entries = agent.session.history().records().len();
            let mut store = SqliteStore::open(&path).unwrap();
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 1);
            store.inject_agent_submission_failure().unwrap();

            assert!(matches!(
                agent.run_pending().await,
                RunOutcome::Failed {
                    code: ErrorCode::Server,
                    ..
                }
            ));
            assert!(agent.session.history().last_step_checkpoint().is_none());
            assert_eq!(agent.session.history().records().len(), baseline_entries);
            assert_eq!(agent.inbox_projection().submissions.len(), 1);
            assert_eq!(agent.inbox_projection().turn.len(), 1);
            let store = SqliteStore::open(&path).unwrap();
            assert_eq!(
                store.agent_table_count("entries").unwrap(),
                baseline_entries as u64
            );
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 1);
            assert_eq!(
                store.agent_run_state().unwrap().phase,
                crate::session::Phase::Idle
            );
            SqliteStore::open(&path)
                .unwrap()
                .clear_agent_failure_injection()
                .unwrap();
        }

        let mut reopened = Agent::new(Box::new(OneReply))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "a4-submission-retry")
            .unwrap();
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert_eq!(
            reopened
                .session
                .history()
                .last_step_checkpoint()
                .map(|point| point.phase),
            Some(StepCheckpointPhase::Closed)
        );
        assert_eq!(reopened.inbox_projection().turn.len(), 0);
        assert_eq!(reopened.inbox_projection().submissions.len(), 1);
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn mainline_a4_derived_meta_failure_rolls_back_checkpoint_and_relations() {
        let path = temp_sqlite_db("a4-meta-rollback");
        let baseline_entries;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "a4-meta-failed")
                .unwrap();
            agent
                .enqueue(Turn::new("meta 失败后重试").request_id("a4-m1"))
                .unwrap();
            baseline_entries = agent.session.history().records().len();
            SqliteStore::open(&path)
                .unwrap()
                .inject_agent_meta_failure()
                .unwrap();

            assert!(matches!(
                agent.run_pending().await,
                RunOutcome::Failed {
                    code: ErrorCode::Server,
                    ..
                }
            ));
            assert!(agent.session.history().last_step_checkpoint().is_none());
            assert_eq!(agent.session.history().records().len(), baseline_entries);
            assert_eq!(agent.inbox_projection().turn.len(), 1);
            let store = SqliteStore::open(&path).unwrap();
            assert_eq!(
                store.agent_table_count("entries").unwrap(),
                baseline_entries as u64
            );
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 1);
            assert_eq!(
                store.agent_run_state().unwrap().phase,
                crate::session::Phase::Idle
            );
            SqliteStore::open(&path)
                .unwrap()
                .clear_agent_failure_injection()
                .unwrap();
        }

        let mut reopened = Agent::new(Box::new(OneReply))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "a4-meta-retry")
            .unwrap();
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert_eq!(
            reopened.session.history().last_step_checkpoint(),
            Some(StepCheckpoint {
                turn: 1,
                step: 1,
                phase: StepCheckpointPhase::Closed,
            })
        );
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        assert_eq!(
            store.agent_run_state().unwrap().phase,
            crate::session::Phase::Idle
        );
        let _ = std::fs::remove_file(&path);
    }
}
