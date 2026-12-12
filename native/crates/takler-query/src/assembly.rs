use super::SummaryNode;

#[derive(Debug, PartialEq)]
pub enum AssemblyError {
    Invalid(&'static str),
    Budget,
}

use AssemblyError::{Budget, Invalid};

/// One private, unpublished view. The caller owns the path index and order.
/// Discard the entire view on any error, including a failed row constructor.
pub struct Assembly {
    scope: String,
    prefix: String,
    depth: Option<usize>,
    size: usize,
    old_size: usize,
    limit: usize,
}

fn level(path: &str) -> usize {
    if path == "/" {
        0
    } else {
        path.matches('/').count()
    }
}

impl Assembly {
    pub fn new(scope: String, depth: Option<usize>, old_size: usize, limit: usize) -> Self {
        Self {
            prefix: format!("{}/", scope.trim_end_matches('/')),
            scope,
            depth,
            size: 1024,
            old_size,
            limit,
        }
    }

    /// Query the caller's existing index to avoid a second full set of paths.
    pub fn required_parent<'a>(&self, path: &'a str) -> Option<&'a str> {
        if path == self.scope {
            return None;
        }
        match path.rsplit_once('/') {
            Some(("", _)) | None => Some("/"),
            Some((parent, _)) => Some(parent),
        }
    }

    pub fn append(
        &mut self,
        n: &SummaryNode,
        duplicate: bool,
        has_parent: bool,
    ) -> Result<(), AssemblyError> {
        if duplicate {
            return Err(Invalid("duplicate query node"));
        }
        if n.path != self.scope && !n.path.starts_with(&self.prefix) {
            return Err(Invalid("query node outside requested scope"));
        }
        if self
            .depth
            .is_some_and(|max| level(&n.path).saturating_sub(level(&self.scope)) > max)
        {
            return Err(Invalid("query node outside requested depth"));
        }
        if n.path != self.scope && !has_parent {
            return Err(Invalid("query parent is missing"));
        }
        let additional = 512
            + n.path.len()
            + n.node_kind.len()
            + n.type_id.len()
            + n.status.len()
            + n.attempt_id.as_ref().map_or(0, String::len);
        let next = self.size.checked_add(additional).ok_or(Budget)?;
        if next
            .checked_add(self.old_size)
            .is_none_or(|size| size > self.limit)
        {
            return Err(Budget);
        }
        self.size = next;
        Ok(())
    }

    pub fn finish(&self, first: Option<&str>) -> Result<usize, AssemblyError> {
        if first != Some(self.scope.as_str()) {
            return Err(Invalid("query scope root is missing"));
        }
        Ok(self.size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn node(path: &str) -> SummaryNode {
        SummaryNode {
            path: path.into(),
            node_kind: "task".into(),
            type_id: "T".into(),
            status: "queued".into(),
            attempt_id: None,
            submission_unknown: None,
            suspended: false,
        }
    }

    #[test]
    fn scope_and_cross_page_index() {
        let mut view = Assembly::new("/f".into(), Some(1), 0, 4096);
        assert!(view.finish(None).is_err());
        assert_eq!(view.required_parent("/f"), None);
        view.append(&node("/f"), false, false).unwrap();
        assert_eq!(view.required_parent("/f/a"), Some("/f"));
        view.append(&node("/f/a"), false, true).unwrap();
        for (path, duplicate, parent, error) in [
            ("/f/a", true, true, "duplicate query node"),
            ("/f/a/b", false, true, "query node outside requested depth"),
            ("/f2", false, true, "query node outside requested scope"),
            ("/f/b", false, false, "query parent is missing"),
        ] {
            assert_eq!(
                view.append(&node(path), duplicate, parent),
                Err(Invalid(error))
            )
        }
        assert!(view.finish(Some("/f")).is_ok());
    }

    #[test]
    fn old_and_new_views_share_a_byte_budget() {
        let row = node("/测");
        let size = 1024 + 512 + 4 + 4 + 1 + 6;
        let mut view = Assembly::new(row.path.clone(), None, 1, size + 1);
        view.append(&row, false, false).unwrap();
        assert_eq!(view.finish(Some(&row.path)), Ok(size));
        for old in [2, usize::MAX] {
            let mut v = Assembly::new(row.path.clone(), None, old, size + 1);
            assert_eq!(v.append(&row, false, false), Err(Budget));
        }
    }
}
