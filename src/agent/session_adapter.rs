//! 默认会话的装配和基于账本的压缩器适配。
use super::Agent;
use crate::contracts::Event;
use crate::ledger::Ledger;
use crate::ports::{Compactor, MessagePhase};
use crate::session::SessionJournal;
use crate::session_state::Backend;

impl Agent {
    pub(crate) fn ensure_journal_unset(&self) -> std::io::Result<()> {
        if self.session.ledger().has_journal() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Agent 已配置会话日志，不能重复指定后端",
            ));
        }
        Ok(())
    }

    /// 绑定独立的事务日志和该日志在同一版本上的完整重放结果。
    /// 重放记录从序号 0 开始连续编号。写者须在同一事务核对 next_seq，按原顺序返回
    /// 已提交的原事件和时间戳。返回错误须保证已回滚，回执数量、序号或内容异常时必须重开。
    pub fn session_journal(
        self,
        journal: impl SessionJournal<Error = std::io::Error> + Send + 'static,
        records: Vec<crate::contracts::Record>,
    ) -> std::io::Result<Self> {
        self.ensure_journal_unset()?;
        Ok(self.attach_session(Ledger::from_journal(journal, records)?))
    }

    pub(crate) fn attach_session(mut self, ledger: Ledger) -> Self {
        self.session.attach_ledger(ledger);
        self
    }

    /// 账本写盘 / flush / fsync 失败后的错误类别；宿主据此报告存储故障。
    pub fn storage_error_kind(&self) -> Option<std::io::ErrorKind> {
        self.session.ledger().poison_kind()
    }

    /// 为默认 Ledger 会话启用持久压缩。临时变换仍由 TurnHooks::transform_messages 处理。
    pub fn compactor(mut self, c: Box<dyn Compactor>) -> Self {
        self.compactor = Some(c);
        self
    }
}

impl<B: Backend> Agent<B> {
    /// 只有配置了账本压缩器才计算预算。返回 true 表示已提交检查点，须重新投影。
    pub(super) async fn compact_ledger(
        &mut self,
        turn: u64,
        step: u64,
        phase: MessagePhase,
    ) -> std::io::Result<bool> {
        let Some(compactor) = &self.compactor else {
            return Ok(false);
        };
        let Some(source) = self.session.compaction_source() else {
            return Ok(false);
        };
        let phase_name = match phase {
            MessagePhase::BeforeRequest => "before_request",
            MessagePhase::Overflow => "overflow",
        };
        self.loop_sink
            .on_compaction_started(turn, step, phase_name);
        let outcome = match phase {
            MessagePhase::BeforeRequest => {
                let fixed_tokens = crate::compaction::estimate_fixed_context_tokens(
                    self.system_prompt.as_deref(),
                    &self.tools.specs(),
                );
                compactor
                    .maybe_compact_with_diagnostic(source, fixed_tokens, &self.cancel)
                    .await
            }
            MessagePhase::Overflow => {
                compactor
                    .compact_on_overflow_with_diagnostic(source, &self.cancel)
                    .await
            }
        };
        if self.cancel.is_cancelled() {
            self.loop_sink
                .on_compaction(turn, step, phase_name, false, true, None);
            return Ok(false);
        }
        if let Some((up_to_seq, summary)) = outcome.checkpoint {
            self.record(Event::Compaction { up_to_seq, summary })?;
            self.loop_sink
                .on_compaction(turn, step, phase_name, true, false, None);
            return Ok(true);
        }
        self.loop_sink
            .on_compaction(turn, step, phase_name, false, false, outcome.error);
        Ok(false)
    }
}
