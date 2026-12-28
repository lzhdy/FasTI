use crate::contracts::{Event, Record};
use crate::session::{prepare_batch, SessionJournal};

/// 内存模式只需生成已确认记录，历史视图持有唯一副本。
pub(super) struct MemoryJournal;

impl SessionJournal for MemoryJournal {
    type Error = std::io::Error;

    fn commit_batch(&mut self, next_seq: u64, events: Vec<Event>) -> std::io::Result<Vec<Record>> {
        prepare_batch(next_seq, events)
    }
}
