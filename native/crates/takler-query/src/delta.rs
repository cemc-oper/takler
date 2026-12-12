use crate::visible;
use std::collections::BTreeSet;

pub struct Change {
    pub path: String,
    pub invalidate: bool,
    pub summary: bool,
}

#[derive(Default)]
pub struct Selection {
    pub updates: BTreeSet<String>,
    pub invalidated: BTreeSet<String>,
}

fn below(path: &str, ancestors: &BTreeSet<String>) -> bool {
    path.match_indices('/')
        .skip(1)
        .any(|(at, _)| ancestors.contains(&path[..at]))
}

/// A change to the scope itself or an ancestor requires a fresh query.
/// Use component boundaries so that a sibling such as "/f/a-2" cannot
/// obscure an invalidated ancestor of "/f/a/t" in sort order.
pub fn delta(
    scope: &str,
    depth: Option<usize>,
    changes: impl IntoIterator<Item = Change>,
) -> Option<Selection> {
    let mut paths = BTreeSet::new();
    let mut affected = BTreeSet::new();
    for c in changes {
        if c.invalidate && visible(scope, &c.path, None) {
            return None;
        }
        if !visible(&c.path, scope, depth) {
            continue;
        }
        if c.invalidate {
            affected.insert(c.path);
        } else if c.summary {
            paths.insert(c.path);
        }
    }
    let mut invalidated = BTreeSet::new();
    for path in affected {
        if !below(&path, &invalidated) {
            invalidated.insert(path);
        }
    }
    paths.retain(|path| !invalidated.contains(path) && !below(path, &invalidated));
    Some(Selection {
        updates: paths,
        invalidated,
    })
}

#[test]
fn no_old_children_below_a_replaced_scope() {
    let changes = || {
        [
            ("/f/a", true),
            ("/f/a-2", true),
            ("/f/a/b", true),
            ("/f/a/t", false),
            ("/f/b", false),
            ("/f/b", false),
            ("/other", false),
        ]
        .map(|(path, invalidate)| Change {
            path: path.into(),
            invalidate,
            summary: true,
        })
    };
    let selected = delta("/f", None, changes()).unwrap();
    assert_eq!(selected.updates, BTreeSet::from(["/f/b".into()]));
    assert_eq!(
        selected.invalidated,
        BTreeSet::from(["/f/a".into(), "/f/a-2".into()])
    );
    assert!(delta("/f/a/t", None, changes()).is_none());
    assert!(delta("/f", Some(0), changes()).unwrap().updates.is_empty());
}
