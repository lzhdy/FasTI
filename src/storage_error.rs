/// 存储操作的状态错误（非 IO 错误）。真实适配器的连接 / SQL / 磁盘错误用
/// [`StoreError::Backend`] 上抛；存储提交失败按致命错误处理，不做进程内盲目重试。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// 提交 id 不存在。
    NotFound(u64),
    /// 当前状态不允许该流转（如对 Queued 提交结算、重复结算）。
    InvalidState(u64, String),
    /// 持久任务已被其他写入者推进，当前执行令牌或前置状态失效。
    Conflict {
        /// 能确定冲突任务时返回其 id；非任务冲突为 None。
        task_id: Option<String>,
        /// 不含存储连接信息的冲突说明。
        message: String,
    },
    /// 底层数据库 / 序列化 / IO 失败。
    Backend(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::NotFound(id) => write!(f, "提交 {id} 不存在"),
            StoreError::InvalidState(id, msg) => write!(f, "提交 {id} 状态非法：{msg}"),
            StoreError::Conflict { message, .. } => write!(f, "存储状态冲突：{message}"),
            StoreError::Backend(msg) => write!(f, "存储后端错误：{msg}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl StoreError {
    /// 返回持久状态冲突对应的任务 id（若错误能定位到单条任务）。
    pub fn conflict_task_id(&self) -> Option<&str> {
        match self {
            Self::Conflict { task_id, .. } => task_id.as_deref(),
            _ => None,
        }
    }
}
