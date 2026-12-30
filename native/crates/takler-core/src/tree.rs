//! The Bunch is a separate root, never a scheduling parent of a flow.
//! Dense preorder intervals let traversal skip descendants without copying.
use crate::{Bunch, Engine, Error, Id, Node, Spec, Status, Value};

impl Node {
    pub fn name(&self) -> &str {
        &self.spec.name
    }

    /// Child definitions live in the ordered arena and are accessed via children().
    pub fn attributes(&self) -> &Spec {
        &self.spec
    }

    /// Expression variables use local scope. Script lookup can also inherit
    /// parameters from ancestors via Engine::parameter.
    pub fn local_parameter(&self, name: &str) -> Option<&Value> {
        self.spec
            .user_parameters
            .iter()
            .find(|p| p.name == name)
            .map(|p| &p.value)
            .or_else(|| self.runtime.generated.get(name))
            .or_else(|| {
                self.runtime
                    .repeat
                    .as_ref()
                    .filter(|r| r.name == name)
                    .map(|r| &r.value)
            })
    }

    pub fn event(&self, name: &str) -> Option<bool> {
        self.spec
            .events
            .iter()
            .position(|item| item.name == name)
            .map(|i| self.runtime.events[i])
    }

    pub fn meter(&self, name: &str) -> Option<i64> {
        self.spec
            .meters
            .iter()
            .position(|item| item.name == name)
            .map(|i| self.runtime.meters[i])
    }

    pub fn computed_status(&self) -> Status {
        self.child_counts
            .iter()
            .rposition(|n| *n > 0)
            .map_or(self.runtime.status, |ordinal| Status::ALL[ordinal])
    }
}

impl Status {
    pub(crate) const ALL: [Self; 6] = [
        Self::Unknown,
        Self::Complete,
        Self::Queued,
        Self::Submitted,
        Self::Active,
        Self::Aborted,
    ];
}

impl Engine {
    pub fn bunch(&self) -> &Bunch {
        &self.bunch
    }

    pub fn bunch_status(&self) -> Status {
        self.flows()
            .map(Node::computed_status)
            .max()
            .unwrap_or(Status::Unknown)
    }

    pub fn flows(&self) -> impl Iterator<Item = &Node> {
        self.siblings(0, self.nodes.len())
    }

    pub fn parent(&self, path: &str) -> Result<Option<&Node>, Error> {
        Ok(self.node(path)?.parent.map(|id| &self.nodes[id]))
    }

    /// The node and its descendants in definition order, without scanning
    /// unrelated flows or relying on the size of the last change batch.
    pub fn subtree(&self, path: &str) -> Result<&[Node], Error> {
        let id = self.id(path)?;
        Ok(&self.nodes[id..self.nodes[id].end])
    }

    pub fn children(&self, path: &str) -> Result<impl Iterator<Item = &Node>, Error> {
        let id = self.id(path)?;
        Ok(self.siblings(id + 1, self.nodes[id].end))
    }

    fn siblings(&self, mut next: Id, end: Id) -> impl Iterator<Item = &Node> {
        std::iter::from_fn(move || {
            if next >= end {
                return None;
            }
            let n = &self.nodes[next];
            next = n.end;
            Some(n)
        })
    }
}
