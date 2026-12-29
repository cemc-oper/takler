//! A child message is always scoped to the reporting task. The owner of
//! an event or meter may be a separate node in that task's flow.
use crate::{Engine, Error, JobPassword, NodeKey, Report, Update};
use subtle::ConstantTimeEq;

/// The host controls the transport policy. A private trusted verdict is
/// deliberately absent from all deserializable command types.
pub enum ChildCredential<'a> {
    HostAccepted,
    Password(&'a JobPassword),
}

pub struct ChildIdentity<'a> {
    pub task: NodeKey,
    pub generation: &'a str,
    pub attempt_id: &'a str,
    pub credential: ChildCredential<'a>,
}
pub enum ChildMessage<'a> {
    Report {
        report: Report,
        when: Option<String>,
    },
    Attribute {
        target: NodeKey,
        value: Update<'a>,
    },
}

impl Engine {
    /// Check the current attempt before disclosing a refusal specific to its run.
    pub fn validate_child(&self, proof: ChildIdentity<'_>) -> Result<(), Error> {
        self.identify_child(proof).map(drop)
    }

    fn identify_child(&self, proof: ChildIdentity<'_>) -> Result<(usize, u64), Error> {
        let mismatch = Error::AttemptMismatch;
        let id = self.slot(proof.task).map_err(|_| mismatch)?;
        let n = &self.nodes[id];
        let e = n.execution();
        if !n.kind().is_task()
            || !n.status().holds_resources()
            || self.actions().any(|p| p.id == id && p.prior.is_some())
            || proof.generation.is_empty()
            || proof.attempt_id.is_empty()
            || self.flow_state(id).definition_generation.as_deref() != Some(proof.generation)
        {
            return Err(Error::AttemptMismatch);
        }
        let details = e.details.as_deref().ok_or(Error::AttemptMismatch)?;
        if details.attempt_id.as_deref() != Some(proof.attempt_id) {
            return Err(Error::AttemptMismatch);
        }
        if let ChildCredential::Password(given) = proof.credential {
            let expected = details.password.as_ref().ok_or(Error::AttemptMismatch)?;
            if given.expose().is_empty()
                || !bool::from(
                    given
                        .expose()
                        .as_bytes()
                        .ct_eq(expected.expose().as_bytes()),
                )
            {
                return Err(Error::AttemptMismatch);
            }
        }
        Ok((id, e.attempt.ok_or(Error::AttemptMismatch)?))
    }

    pub fn apply_child(
        &mut self,
        proof: ChildIdentity<'_>,
        message: ChildMessage<'_>,
    ) -> Result<(), Error> {
        let (id, attempt) = self.identify_child(proof)?;
        match message {
            ChildMessage::Report { report, when } => self.report_at(id, attempt, report, when),
            ChildMessage::Attribute { target, value } => {
                let dest = self.slot(target).map_err(|_| Error::AttemptMismatch)?;
                if self.nodes[id].flow != self.nodes[dest].flow {
                    return Err(Error::AttemptMismatch);
                }
                self.apply_attribute(target, value)
            }
        }
    }
}
