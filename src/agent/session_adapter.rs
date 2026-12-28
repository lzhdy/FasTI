//! 默认会话的装配和基于账本的压缩器适配。
use super::Agent;
use crate::ledger::Ledger;
use crate::ports::Compactor;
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

    pub fn compactor(mut self, c: Box<dyn Compactor>) -> Self {
        self.compactor = c;
        self
    }
}

impl<B: Backend> Agent<B> {
    pub(super) async fn compaction_checkpoint(
        &self,
        fixed_tokens: Option<u64>,
    ) -> Option<(u64, String)> {
        let source = self.session.compaction_source()?;
        match fixed_tokens {
            Some(tokens) => {
                self.compactor
                    .maybe_compact(source, tokens, &self.cancel)
                    .await
            }
            None => {
                self.compactor
                    .compact_on_overflow(source, &self.cancel)
                    .await
            }
        }
    }
}
