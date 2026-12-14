//! Public QueryDocument v1 types. These fields grant no scheduling authority.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

pub const MAX_PAGE_BYTES: usize = 262_144;
pub const MAX_PAGE_NODES: usize = 2048;
pub type Generations = BTreeMap<String, String>;

pub fn valid_path(p: &str) -> bool {
    p == "/"
        || p.strip_prefix('/').is_some_and(|rest| {
            rest.split('/')
                .all(|s| !matches!(s, "" | "." | "..") && !s.bytes().any(|c| c <= 31))
        })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SummaryNode {
    pub path: String,
    pub node_kind: String,
    pub type_id: String,
    pub status: String,
    pub suspended: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submission_unknown: Option<bool>,
}

impl SummaryNode {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !valid_path(&self.path)
            || !matches!(
                self.node_kind.as_str(),
                "bunch" | "flow" | "container" | "task"
            )
            || !matches!(
                self.status.as_str(),
                "unknown" | "queued" | "submitted" | "active" | "complete" | "aborted"
            )
            || self.type_id.is_empty()
            || self
                .attempt_id
                .as_ref()
                .is_some_and(|s| self.node_kind != "task" || s.is_empty())
            || self
                .submission_unknown
                .is_some_and(|v| !v || self.status != "submitted" || self.attempt_id.is_none())
        {
            return Err("invalid summary node");
        }
        Ok(())
    }

    pub fn flow_path(&self) -> Option<&str> {
        if self.path == "/" {
            return None;
        }
        self.path
            .strip_prefix('/')
            .map(|tail| &self.path[..tail.find('/').map_or(self.path.len(), |x| x + 1)])
    }
}

/// Validate every real node, including pages whose header is checked by Python.
pub fn validate_page(nodes: &[SummaryNode], generations: &Generations) -> Result<(), &'static str> {
    if nodes.len() > MAX_PAGE_NODES {
        return Err("too many nodes");
    }
    for (path, generation) in generations {
        if !valid_path(path)
            || path == "/"
            || path.matches('/').count() != 1
            || generation.is_empty()
        {
            return Err("invalid flow generation");
        }
    }
    let mut seen = HashSet::with_capacity(nodes.len());
    for node in nodes {
        node.validate()?;
        if !seen.insert(&node.path) {
            return Err("duplicate node path");
        }
        if node
            .flow_path()
            .is_some_and(|p| !generations.contains_key(p))
        {
            return Err("missing flow generation");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    #[test]
    fn python_page_cases() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/pages.json")).unwrap();
        for case in fixtures.as_array().unwrap() {
            let p = &case["page"];
            let nodes = serde_json::from_value::<Vec<SummaryNode>>(p["nodes"].clone());
            let generations = serde_json::from_value::<Generations>(p["flow_generations"].clone());
            let accepted = match (nodes, generations) {
                (Ok(ns), Ok(gs)) => validate_page(&ns, &gs).is_ok(),
                _ => false,
            };
            assert_eq!(accepted, case["valid"], "{}", case["case"]);
        }
    }
}
