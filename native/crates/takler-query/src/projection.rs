use std::collections::HashSet;
use takler_protocol::SummaryNode;

pub fn encode_summary(node: &SummaryNode) -> Result<Vec<u8>, &'static str> {
    node.validate()?;
    serde_json::to_vec(node).map_err(|_| "invalid summary")
}

pub fn visible(path: &str, scope: &str, depth: Option<usize>) -> bool {
    if path == scope {
        return true;
    }
    let Some(rest) = path
        .strip_prefix(scope.trim_end_matches('/'))
        .and_then(|p| p.strip_prefix('/'))
    else {
        return false;
    };
    depth.is_none_or(|d| rest.split('/').count() <= d)
}

/// Build only the payload of one page. Session identities, final byte limits
/// and publication remain with the host that owns the signed cursor.
pub struct PageBuilder {
    pub data: Vec<u8>,
    pub generations: Vec<(String, String)>,
    seen: HashSet<String>,
    count: usize,
    estimated: usize,
    max_nodes: usize,
    target: usize,
    max_bytes: usize,
}
impl PageBuilder {
    pub fn new(max_nodes: usize, target: usize, max_bytes: usize) -> Self {
        Self {
            data: Vec::new(),
            generations: Vec::new(),
            seen: HashSet::new(),
            count: 0,
            estimated: 1200,
            max_nodes,
            target,
            max_bytes,
        }
    }

    /// Return false without consuming the row when another page is needed.
    pub fn push(&mut self, raw: &[u8], flow: Option<(&str, &str)>) -> Result<bool, &'static str> {
        let extra = flow.filter(|(key, _)| !self.seen.contains(*key));
        let size =
            raw.len() + 2 + extra.map_or(0, |(name, generation)| name.len() + generation.len() + 8);
        if self.count > 0 && (self.count >= self.max_nodes || self.estimated + size > self.target) {
            return Ok(false);
        }
        if size + 1200 > self.max_bytes {
            return Err("summary node exceeds page budget");
        }
        if let Some((name, generation)) = extra {
            self.seen.insert(name.into());
            self.generations.push((name.into(), generation.into()));
        }
        if self.count > 0 {
            self.data.push(b',')
        }
        self.data.extend_from_slice(raw);
        self.count += 1;
        self.estimated += size;
        Ok(true)
    }
}

#[test]
fn page_boundaries_and_scope_segments() {
    assert!(visible("/a/t", "/a", Some(1)));
    assert!(!visible("/ab", "/a", None));
    assert!(!visible("/a/t", "/", Some(1)));
    assert!(visible("/", "/", Some(0)));
    let mut p = PageBuilder::new(2, 230000, 262144);
    assert!(p.push(b"{}", None).unwrap());
    assert!(p.push(b"{}", Some(("/f", "1"))).unwrap());
    assert!(!p.push(b"{}", Some(("/g", "2"))).unwrap());
    assert_eq!(p.data, b"{},{}");
    assert_eq!(p.generations.len(), 1);
    assert!(PageBuilder::new(2, 1234, 1201).push(b"{}", None).is_err());
}
