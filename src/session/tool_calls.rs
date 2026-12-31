//! Tool identity is scoped to a single assistant batch / step.
use crate::contracts::ToolCall;
use std::collections::HashMap;

#[derive(Clone, Copy)]
pub(crate) enum CallIdIssue {
    Blank,
    Duplicate,
}

impl CallIdIssue {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Blank => "blank_call_id",
            Self::Duplicate => "duplicate_call_id",
        }
    }

    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Blank => "模型返回了空的工具调用 call_id（空字符串或纯空白），已拒绝执行该批次",
            Self::Duplicate => "模型在同一步返回重复的工具调用 call_id，已拒绝执行该批次",
        }
    }
}

#[derive(Default)]
pub(crate) struct CallIds<'a>(HashMap<&'a str, usize>);

impl<'a> CallIds<'a> {
    pub(crate) fn add(&mut self, calls: &'a [ToolCall]) {
        for call in calls {
            *self.0.entry(&call.id).or_default() += 1;
        }
    }

    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }

    pub(crate) fn issue_for(&self, id: &str) -> Option<CallIdIssue> {
        if id.trim().is_empty() {
            Some(CallIdIssue::Blank)
        } else if self.0.get(id).is_some_and(|&count| count > 1) {
            Some(CallIdIssue::Duplicate)
        } else {
            None
        }
    }

    pub(crate) fn issue(&self) -> Option<CallIdIssue> {
        if self.0.keys().any(|id| id.trim().is_empty()) {
            Some(CallIdIssue::Blank)
        } else if self.0.values().any(|&count| count > 1) {
            Some(CallIdIssue::Duplicate)
        } else {
            None
        }
    }

    pub(crate) fn declares_once(&self, id: &str) -> bool {
        self.0.get(id) == Some(&1)
    }

    pub(crate) fn usable_ids(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.0
            .keys()
            .copied()
            .filter(|id| self.issue_for(id).is_none())
    }
}
