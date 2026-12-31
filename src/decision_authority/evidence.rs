//! One explicitly triggered check against the observer's read-only fact stream.
use super::{Change, Principal, Proposal, ProposalSource, References};
use crate::observability::{Fact, FactQuery, FactQueryTransport};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path, sync::Mutex};

const MAX_AGE_MS: u64 = 5 * 60 * 1000;

pub fn proposer() -> Principal {
    Principal::new("system", "evidence_growth")
}

#[derive(Serialize, Deserialize)]
pub struct Check {
    pub current: Change,
    pub published_version: u64,
}

/// The failure is useful only together with the actual tool revision and model request.
pub struct ToolFailure<'a> {
    pub failure: &'a Fact,
    pub tool: &'a Fact,
    pub model: &'a Fact,
}

pub trait EvidenceStrategy: Send + Sync {
    fn propose(&self, evidence: ToolFailure<'_>, current: &Change) -> Option<Change>;
}

/// Match an exact implementation and observed diagnostic before replacing the
/// implementation. Tool-specific behavior lives in operator configuration.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacementRule {
    tool: String,
    executor: String,
    error: String,
    before: serde_json::Value,
    after: serde_json::Value,
}

impl ReplacementRule {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let data = std::fs::read(path).map_err(|e| format!("读取证据规则失败：{e}"))?;
        let rule: Self = serde_json::from_slice(&data).map_err(|e| format!("证据规则无效：{e}"))?;
        if rule.tool.trim().is_empty()
            || rule.executor.trim().is_empty()
            || rule.error.trim().is_empty()
            || !rule.before.is_object()
            || !rule.after.is_object()
            || rule.before == rule.after
        {
            return Err("证据规则须指定工具、错误摘要和不同的实现".into());
        }
        Ok(rule)
    }
}

impl EvidenceStrategy for ReplacementRule {
    fn propose(&self, evidence: ToolFailure<'_>, current: &Change) -> Option<Change> {
        if current.target.id != self.tool
            || evidence.tool.data["name"].as_str() != Some(&self.tool)
            || current.payload["executor"].as_str() != Some(&self.executor)
            || current.payload["implementation"] != self.before
            || evidence.failure.error.as_ref()?.message != self.error
        {
            return None;
        }
        let mut change = current.clone();
        change.payload["implementation"] = self.after.clone();
        Some(change)
    }
}

struct Reader {
    query: Box<dyn FactQueryTransport>,
    handled: HashSet<u64>,
}

/// One service instance is bound to one runtime's observation session.
/// A restarted runtime uses a fresh session, so previous facts cannot be reused.
pub struct EvidenceChecks {
    session_id: String,
    strategy: Box<dyn EvidenceStrategy>,
    reader: Mutex<Reader>,
}

impl EvidenceChecks {
    pub fn new(
        session_id: String,
        query: impl FactQueryTransport + 'static,
        strategy: impl EvidenceStrategy + 'static,
    ) -> Self {
        Self {
            session_id,
            strategy: Box::new(strategy),
            reader: Mutex::new(Reader {
                query: Box::new(query),
                handled: HashSet::new(),
            }),
        }
    }

    pub fn source(&self, check: Check) -> impl ProposalSource + '_ {
        SingleCheck {
            checks: self,
            check: Some(check),
        }
    }
}

struct SingleCheck<'a> {
    checks: &'a EvidenceChecks,
    check: Option<Check>,
}

impl ProposalSource for SingleCheck<'_> {
    fn next_proposal(&mut self) -> Result<Option<Proposal>, String> {
        let Some(check) = self.check.take() else {
            return Ok(None);
        };
        let checks = self.checks;
        let current = check.current;
        if current.target.kind != "tool"
            || current.operation != "update_tool"
            || current.target.version.is_none()
        {
            return Err("证据检查需要已发布工具的更新目标".into());
        }
        let mut reader = checks.reader.lock().map_err(|_| "证据检查不可用")?;
        let Reader { query, handled } = &mut *reader;
        let now = crate::authority_contracts::millis();
        let mut recent = FactQuery::new()
            .session_id(&checks.session_id)
            .module("tool");
        recent.since_ms = Some(now.saturating_sub(MAX_AGE_MS));
        recent.until_ms = Some(now);
        let ends = all_facts(query.as_mut(), recent.kind("tool.execution.ended"))?;
        let mut publications = all_facts(
            query.as_mut(),
            FactQuery::new()
                .session_id(&checks.session_id)
                .module("tool")
                .kind("tool.lifecycle.publish"),
        )?;
        publications.extend(all_facts(
            query.as_mut(),
            FactQuery::new()
                .session_id(&checks.session_id)
                .module("tool")
                .kind("tool.lifecycle.restore"),
        )?);
        let publication = publications
            .iter()
            .filter(|fact| {
                fact.status == "ok" && fact.data["name"].as_str() == Some(&current.target.id)
            })
            .max_by_key(|fact| fact.id);
        let Some(publication) = publication else {
            return Ok(None);
        };
        if publication.data["version"].as_u64() != Some(check.published_version) {
            return Ok(None);
        }
        for failure in ends
            .iter()
            .rev()
            .filter(|f| f.status == "error" && f.id > publication.id)
        {
            if handled.contains(&failure.id) {
                continue;
            }
            let (Some(run_id), Some(call_id), Some(turn), Some(step)) = (
                &failure.run_id,
                &failure.call_id,
                failure.turn,
                failure.step,
            ) else {
                continue;
            };
            let facts = all_facts(
                query.as_mut(),
                FactQuery::for_run(run_id)
                    .session_id(&checks.session_id)
                    .step(turn, step),
            )?;
            let Some(tool) = facts.iter().find(|fact| {
                fact.kind == "tool.execution.started"
                    && fact.operation_id == failure.operation_id
                    && fact.call_id.as_ref() == Some(call_id)
                    && fact.id > publication.id
                    && fact.id < failure.id
                    && fact.data["name"].as_str() == Some(&current.target.id)
                    && fact.data["version"]
                        .as_str()
                        .and_then(|v| v.parse::<u64>().ok())
                        == Some(check.published_version)
            }) else {
                continue;
            };
            let Some(call) = facts.iter().rev().find(|fact| {
                fact.kind == "model.tool_call.complete"
                    && fact.call_id.as_ref() == Some(call_id)
                    && fact.data["name"].as_str() == Some(&current.target.id)
                    && fact.id < tool.id
            }) else {
                continue;
            };
            let Some(model) = facts.iter().rev().find(|fact| {
                fact.kind == "model.attempt.started"
                    && fact.id < call.id
                    && fact.data["model"].as_str().is_some_and(|m| !m.is_empty())
            }) else {
                continue;
            };
            let Some(change) = checks.strategy.propose(
                ToolFailure {
                    failure,
                    tool,
                    model,
                },
                &current,
            ) else {
                continue;
            };
            if change.target != current.target
                || change.scope != current.scope
                || change.operation != current.operation
                || change.payload == current.payload
            {
                return Err("证据策略不能改变提案目标、范围或操作".into());
            }
            if crate::authority_contracts::millis().saturating_sub(failure.ts_ms) > MAX_AGE_MS {
                continue;
            }
            // Claim before issuing a decision, including denial and unknown delivery.
            handled.insert(failure.id);
            return Ok(Some(Proposal {
                proposer: proposer(),
                change,
                references: References {
                    evidence_ids: [failure.id, tool.id, model.id]
                        .map(|id| format!("observation:{id}"))
                        .to_vec(),
                    run_id: Some(run_id.clone()),
                    operation_id: Some(failure.operation_id.clone()),
                    call_id: Some(call_id.clone()),
                },
            }));
        }
        Ok(None)
    }
}

fn all_facts(
    query: &mut dyn FactQueryTransport,
    mut filter: FactQuery,
) -> Result<Vec<Fact>, String> {
    let mut facts = Vec::new();
    loop {
        let page = query.query(&filter)?;
        if !page.invalid_records.is_empty() {
            return Err("观察证据存在无法解析的记录".into());
        }
        facts.extend(page.facts);
        if !page.has_more {
            return Ok(facts);
        }
        if page.next_after_id <= filter.after_id {
            return Err("观察证据分页游标未前进".into());
        }
        filter.after_id = page.next_after_id;
    }
}
