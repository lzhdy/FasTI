//! 事件溯源的收件箱 / 提交状态机（问题 004，对齐 DSH `agent/inbox` 投影）。
//!
//! 与 [`crate::store`] 的关系：[`crate::store`] / [`crate::sqlite_store`] 是“关系表 + 短事务”
//! 的候选后端实验（尚未接 Agent）；当前走 DSH 路线——认领 / 退回 / 结算都是不可变事件，
//! 作为 [`crate::ledger::Event::Inbox`] 与用户消息、工具调用共用同一只 JSONL 追加账本。
//! Agent 运行期在账本 fsync 成功后把事件增量 `apply` 进内存投影，启动时由
//! [`crate::ledger::Ledger::inbox_flow`] 全量 [`fold`] 重建，避免 JSONL 与 SQLite 两套事实源双写。
//!
//! 认领分两段（对应 DSH `claim.pending` 与 `step/start`）：
//! 1. [`InboxEvent::Claimed`] 把一个步边界批次移出队列，进入“尚未开步”的 pending；
//!    此时取消 / 准入拒绝可用 [`InboxEvent::ReturnClaimed`] 整批按原序退回队首。
//! 2. [`InboxEvent::StepOpened`]（对应 `StepStarted`）后批次固化为已开步，不再退回；
//!    此后中断走崩溃恢复 / 工具闭合，而不是把消息塞回队列。

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::store::{NewSubmission, QueueMode, SettleOutcome};

/// 收件箱生命周期事件；顺序即事实，重放结果必须确定。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InboxEvent {
    /// 一条提交被接受并进对应队列；相同 `request_id` 的重放不重复入队。
    Submitted { id: u64, draft: NewSubmission },
    /// 一个步边界批次被认领（step 全部，第一步可再带一个 turn 队首）。
    Claimed { ids: Vec<u64> },
    /// 认领批次已真正开步（`StepStarted`），pending 清空且不可再退回。
    StepOpened,
    /// 把尚未开步的最近认领批次整批按原序退回各队列队首。
    ReturnClaimed,
    /// 首条用户条目已写入对话账本，立即关联其序号（不必等到结算）。
    /// 对齐 pi：输入入账拿到 `entry.id` 后，placed 提交即挂上该关联。
    EntryLinked {
        id: u64,
        entry_seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<u64>,
    },
    /// 认领提交结算，并可关联入账的用户条目序号。
    Settled {
        id: u64,
        outcome: SettleOutcome,
        entry_seq: Option<u64>,
    },
    /// 认领开跑前显式撤回一条仍在队列的提交；不经过认领 / 用户入账，
    /// 直接以未答复撤回原因终态移出队列（对齐 pi 撤回 queued submission、
    /// DSH 以 `outcome:"canceled"` 的 splice 移除待处理输入）。
    Withdrawn { id: u64, reason: String },
}

/// 提交在投影中的状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FlowStatus {
    Queued,
    /// 已认领；`opened=false` 是可退回的 pending，`true` 表示已开步。
    Claimed {
        opened: bool,
    },
    Settled(SettleOutcome),
}

/// 一条提交的投影记录。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowSubmission {
    pub id: u64,
    pub request_id: String,
    pub draft: NewSubmission,
    pub status: FlowStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_seq: Option<u64>,
    /// 首次 `Submitted` 所在账本记录的墙钟毫秒；纯事件内存 fold 没有信封时间。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_ts_ms: Option<u64>,
    /// 首次 EntryLinked 声明的所属轮次；旧记录或缺关联时为空。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<u64>,
}

/// 折叠得到的收件箱当前态。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct InboxFlow {
    pub step: Vec<u64>,
    pub turn: Vec<u64>,
    pub submissions: HashMap<u64, FlowSubmission>,
    /// request_id → 首次提交 id 的派生索引；不写入序列化快照，反序列化时重建。
    #[serde(skip)]
    request_ids: HashMap<String, u64>,
    /// 最近一个尚未 [`InboxEvent::StepOpened`] 的认领批次，保持认领顺序。
    pending: Vec<u64>,
}

#[derive(Deserialize)]
struct InboxFlowWire {
    step: Vec<u64>,
    turn: Vec<u64>,
    submissions: HashMap<u64, FlowSubmission>,
    #[serde(default)]
    pending: Vec<u64>,
}

impl<'de> Deserialize<'de> for InboxFlow {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = InboxFlowWire::deserialize(deserializer)?;
        Ok(Self {
            request_ids: Self::build_request_ids(&wire.submissions),
            step: wire.step,
            turn: wire.turn,
            submissions: wire.submissions,
            pending: wire.pending,
        })
    }
}

/// 非法状态流转（未知 id、重复结算、开步后退回等）。重放遇到即 fail-closed。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlowError {
    UnknownId(u64),
    Invalid(u64, String),
    Batch(String),
    TurnBoundary(String),
    ToolBoundary(String),
    UsageBoundary(String),
    CompactionBoundary(String),
}

impl std::fmt::Display for FlowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FlowError::UnknownId(id) => write!(f, "提交 {id} 不存在"),
            FlowError::Invalid(id, msg) => write!(f, "提交 {id} 状态非法：{msg}"),
            FlowError::Batch(msg) => write!(f, "认领批次非法：{msg}"),
            FlowError::TurnBoundary(msg) => write!(f, "轮次边界非法：{msg}"),
            FlowError::ToolBoundary(msg) => write!(f, "工具调用边界非法：{msg}"),
            FlowError::UsageBoundary(msg) => write!(f, "模型用量关联非法：{msg}"),
            FlowError::CompactionBoundary(msg) => write!(f, "压缩检查点非法：{msg}"),
        }
    }
}

impl std::error::Error for FlowError {}

impl InboxFlow {
    pub fn new() -> Self {
        Self::default()
    }

    /// 按当前队列计算一个步边界会认领的 id：全部 step，`take_turn` 时再带一个 turn 队首。
    /// 不修改状态；调用方据此生成 [`InboxEvent::Claimed`]。
    pub fn boundary_ids(&self, take_turn: bool) -> Vec<u64> {
        let mut ids = self.step.clone();
        if take_turn {
            if let Some(head) = self.turn.first() {
                ids.push(*head);
            }
        }
        ids
    }

    /// 应用一个不带账本信封的事件，原地更新投影。
    pub fn apply(&mut self, event: &InboxEvent) -> Result<(), FlowError> {
        self.apply_at(event, None)
    }

    /// 应用事件并保留 `Submitted` 信封的创建时间；其他事件不使用该时间。
    pub fn apply_at(&mut self, event: &InboxEvent, ts_ms: Option<u64>) -> Result<(), FlowError> {
        match event {
            InboxEvent::Submitted { id, draft } => self.submit(*id, draft.clone(), ts_ms),
            InboxEvent::Claimed { ids } => self.claim(ids),
            InboxEvent::StepOpened => self.open_step(),
            InboxEvent::ReturnClaimed => self.return_claimed(),
            InboxEvent::EntryLinked {
                id,
                entry_seq,
                turn,
            } => self.link_entry(*id, *entry_seq, *turn),
            InboxEvent::Settled {
                id,
                outcome,
                entry_seq,
            } => self.settle(*id, outcome.clone(), *entry_seq),
            InboxEvent::Withdrawn { id, reason } => self.withdraw(*id, reason),
        }
    }

    /// 事件直接影响到的提交 id，供运行期发布读模型时避免扫描全部提交。
    /// `StepOpened` / `ReturnClaimed` 自身不带 id，取应用事件前的 pending 批次。
    pub fn affected_ids(&self, event: &InboxEvent) -> Vec<u64> {
        match event {
            InboxEvent::Submitted { id, .. }
            | InboxEvent::EntryLinked { id, .. }
            | InboxEvent::Settled { id, .. }
            | InboxEvent::Withdrawn { id, .. } => vec![*id],
            InboxEvent::Claimed { ids } => ids.clone(),
            InboxEvent::StepOpened | InboxEvent::ReturnClaimed => self.pending.clone(),
        }
    }

    fn submit(
        &mut self,
        id: u64,
        draft: NewSubmission,
        created_ts_ms: Option<u64>,
    ) -> Result<(), FlowError> {
        // 幂等：相同 request_id、相同提交 id 的重复事件保留首次内容。
        // 同一个幂等键若试图绑定新 id，说明准入或日志身份已错位，不能静默
        // 忽略后让后续 Claimed / Settled 指向一个从未建立的提交。
        if let Some(existing) = self.id_for_request(&draft.request_id) {
            if existing != id {
                return Err(FlowError::Invalid(
                    id,
                    format!("request_id 已绑定提交 {existing}，不能重复绑定到 {id}"),
                ));
            }
            return Ok(());
        }
        if self.submissions.contains_key(&id) {
            return Err(FlowError::Invalid(
                id,
                "提交 id 已存在，不能由不同 request_id 重复创建".into(),
            ));
        }
        let queue = match draft.mode {
            QueueMode::Steer => &mut self.step,
            QueueMode::FollowUp => &mut self.turn,
        };
        queue.push(id);
        self.request_ids.insert(draft.request_id.clone(), id);
        self.submissions.insert(
            id,
            FlowSubmission {
                id,
                request_id: draft.request_id.clone(),
                draft,
                status: FlowStatus::Queued,
                entry_seq: None,
                created_ts_ms,
                turn: None,
            },
        );
        Ok(())
    }

    fn build_request_ids(submissions: &HashMap<u64, FlowSubmission>) -> HashMap<String, u64> {
        submissions
            .values()
            .map(|submission| (submission.request_id.clone(), submission.id))
            .collect()
    }

    fn claim(&mut self, ids: &[u64]) -> Result<(), FlowError> {
        if ids.is_empty() {
            return Err(FlowError::Batch("不能认领空批次".into()));
        }
        if !self.pending.is_empty() {
            return Err(FlowError::Batch(
                "上一批次尚未开步 / 退回 / 结算，不能再次认领".into(),
            ));
        }
        // 先完整验证再修改：批次中后面的 id 非法时，不能留下前几个已移除的半批。
        // 同一模式的第 N 个 id 必须仍是该队列第 N 个队首，防止越队或重复 id。
        let mut step_claimed = 0usize;
        let mut turn_claimed = 0usize;
        for id in ids {
            let sub = self.submissions.get(id).ok_or(FlowError::UnknownId(*id))?;
            if sub.status != FlowStatus::Queued {
                return Err(FlowError::Invalid(*id, "只有 Queued 提交能被认领".into()));
            }
            let (queue, expected) = match sub.draft.mode {
                QueueMode::Steer => {
                    let expected = step_claimed;
                    step_claimed += 1;
                    (&self.step, expected)
                }
                QueueMode::FollowUp => {
                    let expected = turn_claimed;
                    turn_claimed += 1;
                    (&self.turn, expected)
                }
            };
            if queue.get(expected) != Some(id) {
                return Err(FlowError::Invalid(
                    *id,
                    "认领顺序非法：必须依次取对应队列队首，不能越队或重复认领".into(),
                ));
            }
        }
        for id in ids {
            let sub = self
                .submissions
                .get_mut(id)
                .ok_or(FlowError::UnknownId(*id))?;
            let queue = match sub.draft.mode {
                QueueMode::Steer => &mut self.step,
                QueueMode::FollowUp => &mut self.turn,
            };
            queue.remove(0);
            sub.status = FlowStatus::Claimed { opened: false };
        }
        self.pending = ids.to_vec();
        Ok(())
    }

    fn open_step(&mut self) -> Result<(), FlowError> {
        for id in self.pending.drain(..) {
            let sub = self
                .submissions
                .get_mut(&id)
                .ok_or(FlowError::UnknownId(id))?;
            sub.status = FlowStatus::Claimed { opened: true };
        }
        Ok(())
    }

    fn return_claimed(&mut self) -> Result<(), FlowError> {
        if self.pending.is_empty() {
            return Err(FlowError::Batch("没有可退回的未开步批次".into()));
        }
        // 按队列分组并整体前插，保持批次内原顺序（step 与 turn 分属两条队列）。
        let mut steps = Vec::new();
        let mut turns = Vec::new();
        for id in self.pending.drain(..) {
            let sub = self
                .submissions
                .get_mut(&id)
                .ok_or(FlowError::UnknownId(id))?;
            sub.status = FlowStatus::Queued;
            match sub.draft.mode {
                QueueMode::Steer => steps.push(id),
                QueueMode::FollowUp => turns.push(id),
            }
        }
        if !steps.is_empty() {
            self.step.splice(0..0, steps);
        }
        if !turns.is_empty() {
            self.turn.splice(0..0, turns);
        }
        Ok(())
    }

    /// 首条用户条目入账后立即关联账本序号。只允许在开步后调用：
    /// 未开步认领的不变量是“User 尚未入账”，提前关联会破坏该恢复假设。
    fn link_entry(&mut self, id: u64, entry_seq: u64, turn: Option<u64>) -> Result<(), FlowError> {
        let sub = self
            .submissions
            .get_mut(&id)
            .ok_or(FlowError::UnknownId(id))?;
        match &sub.status {
            FlowStatus::Claimed { opened: true } => {}
            FlowStatus::Claimed { opened: false } => {
                return Err(FlowError::Invalid(id, "开步前不能关联用户入账".into()))
            }
            other => {
                return Err(FlowError::Invalid(
                    id,
                    format!("当前状态 {other:?}，不能关联入账"),
                ))
            }
        }
        if let Some(existing) = sub.entry_seq {
            if existing != entry_seq {
                return Err(FlowError::Invalid(
                    id,
                    format!("入账序号冲突：已关联 {existing}，又收到 {entry_seq}"),
                ));
            }
        }
        if let (Some(existing), Some(declared)) = (sub.turn, turn) {
            if existing != declared {
                return Err(FlowError::Invalid(
                    id,
                    format!("所属 turn 冲突：已关联 {existing}，又收到 {declared}"),
                ));
            }
        }
        if sub.entry_seq.is_none() {
            sub.entry_seq = Some(entry_seq);
        }
        if sub.turn.is_none() {
            sub.turn = turn;
        }
        Ok(())
    }

    fn settle(
        &mut self,
        id: u64,
        outcome: SettleOutcome,
        entry_seq: Option<u64>,
    ) -> Result<(), FlowError> {
        let sub = self
            .submissions
            .get_mut(&id)
            .ok_or(FlowError::UnknownId(id))?;
        match &sub.status {
            FlowStatus::Claimed { .. } => {}
            other => {
                return Err(FlowError::Invalid(
                    id,
                    format!("当前状态 {other:?}，不能结算"),
                ))
            }
        }
        // 未开步就结算（理论上少见）时，把它移出 pending，避免残留批次。
        self.pending.retain(|x| *x != id);
        // 关联可能在入账时已由 EntryLinked 提前写入；结算只补一致的序号，
        // 显式 None 不得覆盖，两个都有却不一致则 fail-closed。
        if let Some(seq) = entry_seq {
            if let Some(existing) = sub.entry_seq {
                if existing != seq {
                    return Err(FlowError::Invalid(
                        id,
                        format!("结算序号 {seq} 与已关联入账 {existing} 不一致"),
                    ));
                }
            }
            sub.entry_seq = Some(seq);
        }
        sub.status = FlowStatus::Settled(outcome);
        Ok(())
    }

    /// 认领开跑前显式撤回一条仍在队列（Queued）的提交：从对应队列移除并置
    /// 未答复终态。已认领 / 已开步可能已入账或产生副作用，已结算不可重复终态，
    /// 未知 id 报错；调用方应只对 Queued 提交追加本事件。
    fn withdraw(&mut self, id: u64, reason: &str) -> Result<(), FlowError> {
        let sub = self
            .submissions
            .get_mut(&id)
            .ok_or(FlowError::UnknownId(id))?;
        if !matches!(sub.status, FlowStatus::Queued) {
            return Err(FlowError::Invalid(
                id,
                format!("当前状态 {:?}，不能撤回未认领提交", sub.status),
            ));
        }
        let queue = match sub.draft.mode {
            QueueMode::Steer => &mut self.step,
            QueueMode::FollowUp => &mut self.turn,
        };
        let pos = queue
            .iter()
            .position(|x| *x == id)
            .ok_or_else(|| FlowError::Invalid(id, "队列与提交状态不一致".into()))?;
        queue.remove(pos);
        sub.status = FlowStatus::Settled(SettleOutcome::Unanswered {
            reason: reason.to_string(),
        });
        Ok(())
    }

    /// 重开 / 崩溃恢复时一条**尚未结算**提交的处置类别（只读派生，不改投影）。
    ///
    /// 对齐 DSH 把“未开步认领”与“`step/start` 后中断”分开的做法
    /// （`packages/core/agent-loop/src/inbox.ts`，HEAD `d87fa15`：
    /// `step/start` 清空 `claim.pending`，`turn/end` 仅 interrupted 时留存，
    /// resume 由 `restoreInterrupted()` 退回）：
    /// - [`UnsettledKind::Queued`]：仍在队列（含从未认领与步前 `ReturnClaimed` 退回），
    ///   无需补偿，重新认领即可。
    /// - [`UnsettledKind::ClaimBeforeStep`]：已 `Claimed` 但无 `StepOpened`，
    ///   用户条目尚未入账，可安全按原序退回队首重排（不产生重复模型调用）。
    /// - [`UnsettledKind::ClaimAfterStep`]：已 `StepOpened` 但未 `Settled`，
    ///   可能已发出模型请求 / 执行工具（含未知副作用），**不得自动退回重放**；
    ///   应随中断轮闭合与工具调用恢复处理。若 `entry_seq` 已由 `EntryLinked`
    ///   写入，可确认 User 已入账；仍为 `None` 时，可能崩在 User 与关联事件
    ///   两次追加之间，需结合对话投影 / RunState 判定，不能据此断言未入账。
    pub fn unsettled(&self) -> Vec<(u64, UnsettledKind)> {
        let mut out = Vec::new();
        for (id, sub) in &self.submissions {
            let kind = match &sub.status {
                FlowStatus::Settled(_) => continue,
                FlowStatus::Queued => UnsettledKind::Queued,
                FlowStatus::Claimed { opened: false } => UnsettledKind::ClaimBeforeStep,
                FlowStatus::Claimed { opened: true } => UnsettledKind::ClaimAfterStep,
            };
            out.push((*id, kind));
        }
        // HashMap 遍历无序；按 id 升序保证重放 / 恢复决策确定。
        out.sort_by_key(|(id, _)| *id);
        out
    }

    /// 是否存在一个已认领但尚未开步、可幂等退回的批次。
    ///
    /// `open_step` 会清空 `pending` 并把状态置为已开步，因此 `pending` 非空
    /// 即对应 [`UnsettledKind::ClaimBeforeStep`]；启动恢复据此决定是否追加
    /// [`InboxEvent::ReturnClaimed`]，避免对空批次调用退回（本项目空退回报错，
    /// 而 DSH `returnClaim` 对空认领是 no-op，调用前先判空以对齐其幂等语义）。
    pub fn has_unopened_claim(&self) -> bool {
        !self.pending.is_empty()
    }

    /// 按调用方幂等键返回首次提交 id（对齐 pi `submissionByRequest`）；
    /// 同 id 的重复 `Submitted` 在 fold 时被忽略，同键绑定不同 id 则拒绝。
    pub fn id_for_request(&self, request_id: &str) -> Option<u64> {
        self.request_ids.get(request_id).copied()
    }

    pub(crate) fn pending_ids(&self) -> Vec<u64> {
        self.pending.clone()
    }
}

/// 未结算提交在崩溃恢复时的安全分类，见 [`InboxFlow::unsettled`]。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnsettledKind {
    Queued,
    ClaimBeforeStep,
    ClaimAfterStep,
}

/// 从完整事件序列确定性重放。
pub fn fold(events: impl IntoIterator<Item = InboxEvent>) -> Result<InboxFlow, FlowError> {
    let mut flow = InboxFlow::new();
    for event in events {
        flow.apply(&event)?;
    }
    Ok(flow)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::NewSubmission;

    fn input(id: u64, request_id: &str, text: &str, mode: QueueMode) -> InboxEvent {
        let mut draft = NewSubmission::user_text(request_id, text);
        draft.mode = mode;
        InboxEvent::Submitted { id, draft }
    }

    #[test]
    fn submit_queues_by_mode_and_dedupes_request_id() {
        let mut flow = fold([
            input(1, "r1", "后续", QueueMode::FollowUp),
            input(2, "r2", "插队", QueueMode::Steer),
        ])
        .unwrap();

        flow.apply(&input(1, "r1", "重复幂等", QueueMode::Steer))
            .unwrap();
        let error = flow
            .apply(&input(3, "r1", "换一个提交 id", QueueMode::Steer))
            .unwrap_err();
        assert!(matches!(error, FlowError::Invalid(3, _)), "{error:?}");
        assert!(error.to_string().contains("已绑定提交 1"), "{error}");

        assert_eq!(flow.turn, vec![1]);
        assert_eq!(flow.step, vec![2]);
        assert_eq!(flow.submissions.len(), 2);
        assert!(!flow.submissions.contains_key(&3));
        assert_eq!(flow.submissions[&1].draft.input.text, "后续");
    }

    #[test]
    fn request_index_is_rebuilt_when_deserializing_flow() {
        let flow = fold([
            input(1, "r1", "一", QueueMode::FollowUp),
            input(2, "r2", "二", QueueMode::Steer),
        ])
        .unwrap();
        let encoded = serde_json::to_value(&flow).unwrap();
        assert!(
            encoded.get("request_ids").is_none(),
            "派生索引不应进入快照格式"
        );

        let mut restored: InboxFlow = serde_json::from_value(encoded).unwrap();
        assert_eq!(restored.id_for_request("r1"), Some(1));
        assert_eq!(restored.id_for_request("r2"), Some(2));
        assert_eq!(restored.id_for_request("missing"), None);

        restored
            .apply(&input(1, "r1", "重复", QueueMode::Steer))
            .unwrap();
        assert_eq!(restored.id_for_request("r1"), Some(1));
        assert_eq!(restored.submissions.len(), 2);
        assert_eq!(restored.step, vec![2]);
    }

    #[test]
    fn boundary_claims_all_steps_then_one_turn() {
        let mut flow = fold([
            input(1, "t1", "一", QueueMode::FollowUp),
            input(2, "s1", "插", QueueMode::Steer),
            input(3, "s2", "插2", QueueMode::Steer),
        ])
        .unwrap();

        assert_eq!(flow.boundary_ids(true), vec![2, 3, 1]);
        flow.apply(&InboxEvent::Claimed { ids: vec![2, 3, 1] })
            .unwrap();
        assert!(flow.step.is_empty() && flow.turn.is_empty());
        assert_eq!(flow.pending, vec![2, 3, 1]);
        assert!(matches!(
            flow.submissions[&1].status,
            FlowStatus::Claimed { opened: false }
        ));
    }

    #[test]
    fn claim_rejects_an_id_that_is_not_at_its_queue_head() {
        let mut flow = fold([
            input(1, "t1", "一", QueueMode::FollowUp),
            input(2, "t2", "二", QueueMode::FollowUp),
        ])
        .unwrap();

        let error = flow
            .apply(&InboxEvent::Claimed { ids: vec![2] })
            .unwrap_err();
        assert!(matches!(error, FlowError::Invalid(2, _)), "{error:?}");
        assert_eq!(flow.turn, vec![1, 2]);
        assert!(!flow.has_unopened_claim());
        for id in [1, 2] {
            assert_eq!(flow.submissions[&id].status, FlowStatus::Queued);
        }

        // 后续 id 不存在时，整批在修改前拒绝，不能只留下前一个已移除的 id。
        let error = flow
            .apply(&InboxEvent::Claimed { ids: vec![1, 99] })
            .unwrap_err();
        assert!(matches!(error, FlowError::UnknownId(99)), "{error:?}");
        assert_eq!(flow.turn, vec![1, 2]);
        assert!(!flow.has_unopened_claim());
        assert_eq!(flow.submissions[&1].status, FlowStatus::Queued);
    }

    #[test]
    fn return_before_open_restores_order_and_allows_reclaim() {
        let mut flow = fold([
            input(1, "t1", "一", QueueMode::FollowUp),
            input(2, "t2", "二", QueueMode::FollowUp),
        ])
        .unwrap();

        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();
        flow.apply(&InboxEvent::ReturnClaimed).unwrap();

        assert_eq!(flow.turn, vec![1, 2]);
        assert!(flow.pending.is_empty());
        assert_eq!(flow.submissions[&1].status, FlowStatus::Queued);

        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();
        assert_eq!(flow.pending, vec![1]);
    }

    #[test]
    fn opened_batch_cannot_return_and_settles_with_entry_seq() {
        let mut flow = fold([input(1, "t1", "hi", QueueMode::FollowUp)]).unwrap();
        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();
        flow.apply(&InboxEvent::StepOpened).unwrap();

        // 已开步：pending 已清空，整批退回无对象可退（DSH 走中断恢复，不回队列）。
        assert!(matches!(
            flow.apply(&InboxEvent::ReturnClaimed),
            Err(FlowError::Batch(_))
        ));
        assert!(matches!(
            flow.submissions[&1].status,
            FlowStatus::Claimed { opened: true }
        ));

        flow.apply(&InboxEvent::Settled {
            id: 1,
            outcome: SettleOutcome::Answered,
            entry_seq: Some(7),
        })
        .unwrap();
        assert_eq!(
            flow.submissions[&1].status,
            FlowStatus::Settled(SettleOutcome::Answered)
        );
        assert_eq!(flow.submissions[&1].entry_seq, Some(7));

        // 重复结算被拒。
        assert!(flow
            .apply(&InboxEvent::Settled {
                id: 1,
                outcome: SettleOutcome::Done,
                entry_seq: None
            })
            .is_err());
    }

    #[test]
    fn fold_is_deterministic_from_event_log() {
        let events = vec![
            input(1, "t1", "一", QueueMode::FollowUp),
            input(2, "s1", "插", QueueMode::Steer),
            InboxEvent::Claimed { ids: vec![2] },
            InboxEvent::ReturnClaimed,
            InboxEvent::Claimed { ids: vec![2] },
            InboxEvent::StepOpened,
            InboxEvent::Settled {
                id: 2,
                outcome: SettleOutcome::Done,
                entry_seq: None,
            },
        ];
        let a = fold(events.clone()).unwrap();
        let b = fold(events).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.step, Vec::<u64>::new());
        assert_eq!(a.turn, vec![1]);
        assert!(matches!(
            a.submissions[&2].status,
            FlowStatus::Settled(SettleOutcome::Done)
        ));
    }

    #[test]
    fn unsettled_distinguishes_queued_from_unopened_claim() {
        // id2 / id3 仍在队列；id1 认领后未开步，对应崩溃发生在用户条目入账前，
        // 可安全退回重排。
        let mut flow = fold([
            input(1, "t1", "一", QueueMode::FollowUp),
            input(2, "t2", "二", QueueMode::FollowUp),
            input(3, "t3", "三", QueueMode::FollowUp),
        ])
        .unwrap();
        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();

        assert_eq!(
            flow.unsettled(),
            vec![
                (1, UnsettledKind::ClaimBeforeStep),
                (2, UnsettledKind::Queued),
                (3, UnsettledKind::Queued),
            ]
        );
    }

    #[test]
    fn unsettled_marks_opened_claim_non_replayable_and_excludes_settled() {
        let flow = fold([
            input(3, "s3", "插", QueueMode::Steer),
            input(4, "t4", "四", QueueMode::FollowUp),
            InboxEvent::Claimed { ids: vec![3, 4] },
            InboxEvent::StepOpened,
            InboxEvent::Settled {
                id: 4,
                outcome: SettleOutcome::Answered,
                entry_seq: Some(9),
            },
        ])
        .unwrap();

        // 同批 id4 已结算被排除；id3 已开步未结算，保守归类为不可自动重放。
        assert_eq!(flow.unsettled(), vec![(3, UnsettledKind::ClaimAfterStep)]);
    }

    #[test]
    fn entry_links_right_after_open_and_survives_settle_without_seq() {
        let mut flow = fold([input(1, "t1", "hi", QueueMode::FollowUp)]).unwrap();

        // 未认领 / 未开步都不允许关联：那时 User 尚未入账。
        assert!(flow
            .apply(&InboxEvent::EntryLinked {
                id: 1,
                entry_seq: 5,
                turn: Some(1)
            })
            .is_err());
        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();
        assert!(flow
            .apply(&InboxEvent::EntryLinked {
                id: 1,
                entry_seq: 5,
                turn: Some(1)
            })
            .is_err());

        flow.apply(&InboxEvent::StepOpened).unwrap();
        flow.apply(&InboxEvent::EntryLinked {
            id: 1,
            entry_seq: 5,
            turn: Some(1),
        })
        .unwrap();
        assert_eq!(flow.submissions[&1].entry_seq, Some(5));
        assert_eq!(flow.submissions[&1].turn, Some(1));
        assert!(flow
            .apply(&InboxEvent::EntryLinked {
                id: 1,
                entry_seq: 5,
                turn: Some(2),
            })
            .is_err());

        // 相同序号重放幂等；不同序号冲突 fail-closed。
        flow.apply(&InboxEvent::EntryLinked {
            id: 1,
            entry_seq: 5,
            turn: Some(1),
        })
        .unwrap();
        assert!(flow
            .apply(&InboxEvent::EntryLinked {
                id: 1,
                entry_seq: 6,
                turn: Some(1)
            })
            .is_err());

        // 结算事件不带序号时保留提前写入的关联，不被 None 覆盖。
        flow.apply(&InboxEvent::Settled {
            id: 1,
            outcome: SettleOutcome::Done,
            entry_seq: None,
        })
        .unwrap();
        assert_eq!(flow.submissions[&1].entry_seq, Some(5));

        // 结算带不同序号同样拒绝。
        let mut flow2 = fold([input(2, "t2", "yo", QueueMode::FollowUp)]).unwrap();
        flow2.apply(&InboxEvent::Claimed { ids: vec![2] }).unwrap();
        flow2.apply(&InboxEvent::StepOpened).unwrap();
        flow2
            .apply(&InboxEvent::EntryLinked {
                id: 2,
                entry_seq: 7,
                turn: Some(1),
            })
            .unwrap();
        assert!(flow2
            .apply(&InboxEvent::Settled {
                id: 2,
                outcome: SettleOutcome::Done,
                entry_seq: Some(8),
            })
            .is_err());
    }

    #[test]
    fn queue_id_lists_follow_claim_return_and_open() {
        let mut flow = fold([
            input(1, "t1", "一", QueueMode::FollowUp),
            input(2, "t2", "二", QueueMode::FollowUp),
            input(3, "s1", "插", QueueMode::Steer),
        ])
        .unwrap();

        assert!(!flow.has_unopened_claim());
        assert_eq!(flow.step, vec![3]);
        assert_eq!(flow.turn, vec![1, 2]);

        // 认领队首 turn1 但未开步：pending 非空，Queued 列表只剩 turn2。
        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();
        assert!(flow.has_unopened_claim());
        assert_eq!(flow.turn, vec![2]);

        // 退回后按原序回到 Queued。
        flow.apply(&InboxEvent::ReturnClaimed).unwrap();
        assert!(!flow.has_unopened_claim());
        assert_eq!(flow.turn, vec![1, 2]);

        // 开步后 pending 清空；已开步消息移出 Queued（不自动重放）。
        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();
        flow.apply(&InboxEvent::StepOpened).unwrap();
        assert!(!flow.has_unopened_claim());
        assert_eq!(flow.turn, vec![2]);
    }

    #[test]
    fn withdraw_only_removes_queued_before_claim() {
        let mut flow = fold([
            input(1, "t1", "一", QueueMode::FollowUp),
            input(2, "t2", "二", QueueMode::FollowUp),
        ])
        .unwrap();

        flow.withdraw(2, "aborted").unwrap();
        assert_eq!(flow.turn, vec![1]);
        assert!(matches!(
            &flow.submissions[&2].status,
            FlowStatus::Settled(SettleOutcome::Unanswered { reason }) if reason == "aborted"
        ));

        // 已撤回（已结算）、已认领与未知 id 都不能再按“未认领撤回”处理。
        assert!(flow.withdraw(2, "aborted").is_err());
        flow.apply(&InboxEvent::Claimed { ids: vec![1] }).unwrap();
        assert!(flow.withdraw(1, "aborted").is_err());
        assert!(flow.withdraw(99, "aborted").is_err());
    }
}
