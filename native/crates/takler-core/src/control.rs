use crate::{Engine, Error, Execution, Id, Kind, Status};

#[derive(Debug, Clone, Copy)]
pub enum Dependency {
    All,
    Time,
    Trigger,
}

#[derive(Debug, Clone, Copy)]
pub enum Control {
    Suspend,
    Resume,
    Requeue,
    Free(Dependency),
    Force { status: Status, recursive: bool },
    ForceEvent(bool),
    Run { force: bool },
}

impl Engine {
    pub fn halt(&mut self, halted: bool) {
        self.halted = halted
    }

    /// Execute in command order. Failure on one path does not suppress the rest.
    pub fn batch(&mut self, paths: &[&str], action: Control) -> Vec<Result<(), Error>> {
        paths.iter().map(|p| self.control(p, action)).collect()
    }

    pub fn control(&mut self, path: &str, action: Control) -> Result<(), Error> {
        if let Control::ForceEvent(value) = action {
            let (owner, name) = path
                .rsplit_once(':')
                .ok_or(Error::State("expected an event path"))?;
            let id = self.id(owner)?;
            if !self.started(id) {
                return Err(Error::State("not begun"));
            }
            let node = &mut self.nodes[id];
            let index = node
                .spec
                .events
                .iter()
                .position(|x| x.name == name)
                .ok_or_else(|| Error::NotFound(path.into()))?;
            node.events[index] = value;
            return Ok(());
        }
        let id = self.id(path)?;
        match action {
            Control::Suspend | Control::Resume => {
                self.nodes[id].suspended = matches!(action, Control::Suspend)
            }
            _ if !self.started(id) => return Err(Error::State("not begun")),
            Control::Requeue => return self.requeue(path),
            Control::Free(dep) => {
                let node = &mut self.nodes[id];
                node.free_trigger |= matches!(dep, Dependency::All | Dependency::Trigger);
                node.free_time |= matches!(dep, Dependency::All | Dependency::Time);
            }
            Control::Run { force } => {
                if self.halted
                    || self.pending.is_some()
                    || self.nodes[id].execution.unknown.is_some()
                    || self.nodes[id].kind() != Kind::Task
                    || (!force && self.nodes[id].status.holds_resources())
                    || !self.capacity_available(id)
                {
                    return Err(Error::State("run blocked"));
                }
                self.submit(id);
            }
            Control::Force { status, recursive } => self.force(id, status, recursive)?,
            Control::ForceEvent(_) => unreachable!(),
        }
        Ok(())
    }

    fn force(&mut self, start: Id, status: Status, recursive: bool) -> Result<(), Error> {
        let end = if recursive {
            self.nodes[start].end
        } else {
            start + 1
        };
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        // Validate the whole subtree before changing any reservation.
        for id in start..end {
            let node = &self.nodes[id];
            if node.execution.unknown.is_some()
                && (recursive || !matches!(status, Status::Complete | Status::Aborted))
            {
                return Err(Error::State(
                    "unknown submission requires direct terminal force",
                ));
            }
            if status.holds_resources()
                && node.kind() == Kind::Task
                && (!node.status.holds_resources()
                    || node.execution.attempt.is_none()
                    || !self.capacity_available(id))
            {
                return Err(Error::State("force requires a current attempt"));
            }
        }
        for id in (start..end).rev() {
            if status == Status::Queued {
                self.nodes[id].execution = Execution {
                    try_no: self.nodes[id].execution.try_no,
                    ..Default::default()
                };
            }
            if id == start {
                self.transition(id, status)
            } else {
                self.set_only(id, status)
            }
        }
        Ok(())
    }
}
