//! Deterministic scheduling commands shared by trace tools and the host.
//! Transport authorization, wall-clock reads, credentials and execution are
//! host inputs. A result may carry changes even if a later operation fails.
use crate::{
    ChangeBatch, Control, Dependency, Engine, Error, Outcome, Report, Slice, Spec, Status, Ticket,
    Update,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultKind {
    Submitted,
    Inline,
    Unknown,
    NotStarted,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Begin {
        flow: Option<String>,
        #[serde(default)]
        force: bool,
    },
    BeginAt {
        flow: Option<String>,
        #[serde(default)]
        force: bool,
        initial: String,
        real: String,
    },
    Tick {
        path: String,
        now: String,
    },
    ChangeRepeat {
        path: String,
        number: i64,
    },
    Scan {},
    Start {
        flow: Option<String>,
    },
    Next {
        budget: usize,
    },
    Authorize {
        ticket: Ticket,
    },
    Cancel {
        ticket: Ticket,
    },
    Settle {
        ticket: Ticket,
        outcome: ResultKind,
        #[serde(default)]
        detail: String,
    },
    Failure {
        ticket: Ticket,
        uncertain: bool,
        reason: String,
    },
    CanStart {
        ticket: Ticket,
    },
    Halt {
        value: bool,
    },
    Capacity {
        path: String,
        name: String,
        value: u32,
    },
    Report {
        path: String,
        attempt: u64,
        report: Report,
    },
    Meter {
        source: String,
        attempt: u64,
        path: String,
        name: String,
        value: i64,
    },
    Event {
        source: String,
        attempt: u64,
        path: String,
        name: String,
        value: bool,
    },
    Clock {
        path: String,
        hour: u16,
        minute: u16,
    },
    Requeue {
        path: String,
    },
    Suspend {
        path: String,
    },
    Resume {
        path: String,
    },
    Force {
        path: String,
        status: Status,
        #[serde(default)]
        recursive: bool,
    },
    Free {
        path: String,
    },
    Replace {
        path: String,
        flow: Box<Spec>,
    },
    Load {
        flow: Box<Spec>,
    },
    Delete {
        path: String,
    },
    LoadMany {
        flows: Vec<Spec>,
    },
    Batch {
        paths: Vec<String>,
        action: Control,
    },
    HaltCause {
        cause: crate::HaltCause,
        enabled: bool,
    },
    ResumeService {},
    Shutdown {},
    Evaluate {
        path: String,
        #[serde(default)]
        complete: bool,
    },
    Check {
        path: String,
    },
    SetTrigger {
        path: String,
        text: Option<String>,
        #[serde(default)]
        complete: bool,
        #[serde(default)]
        parse: bool,
    },
    AppendChild {
        path: String,
        child: Box<Spec>,
    },
    ReplaceChild {
        path: String,
        child: Box<Spec>,
    },
    DeleteChild {
        path: String,
    },
    Inspect {
        path: Option<String>,
    },
    Usage {
        path: String,
        name: String,
    },
}

#[derive(Debug)]
pub enum Reply {
    Done,
    Submitted(Vec<String>),
    Step(Slice),
    Bool(bool),
    Batch(Vec<Result<(), Error>>),
    Usage(u32, Vec<String>),
    Inspect(Option<String>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    Changed,
    Unchanged,
    Rejected,
    Partial,
}

#[derive(Debug)]
pub struct CommandResult {
    pub revision: u64,
    pub changes: Option<ChangeBatch>,
    pub result: Result<Reply, Error>,
}

impl CommandResult {
    pub fn effect(&self) -> Effect {
        let (error, partial) = match &self.result {
            Err(_) => (true, false),
            Ok(Reply::Batch(rows)) => (
                rows.iter().any(Result::is_err),
                rows.iter().any(Result::is_ok),
            ),
            Ok(_) => (false, false),
        };
        match (error, self.changes.is_some()) {
            (true, true) => Effect::Partial,
            (true, false) if partial => Effect::Partial,
            (true, false) => Effect::Rejected,
            (false, true) => Effect::Changed,
            (false, false) => Effect::Unchanged,
        }
    }
}

impl Engine {
    /// One publication boundary per top-level command. Raw operations are
    /// available for an outer transaction and must be committed before apply.
    pub fn apply(&mut self, command: Command) -> CommandResult {
        if self.journal.is_dirty() {
            return CommandResult {
                revision: self.revision(),
                changes: None,
                result: Err(Error::State("uncommitted changes")),
            };
        }
        let result = self.execute(command);
        let changes = self.commit();
        CommandResult {
            revision: self.revision(),
            changes,
            result,
        }
    }

    pub fn execute(&mut self, command: Command) -> Result<Reply, Error> {
        let e = self;
        use Command::*;
        match command {
            Begin { flow, force } => e.begin_selected(flow.as_deref(), force)?,
            BeginAt {
                flow,
                force,
                initial,
                real,
            } => e.begin_at(flow.as_deref(), force, &initial, &real)?,
            Tick { path, now } => e.tick(&path, &now)?,
            ChangeRepeat { path, number } => e.set_repeat(e.key(&path)?, number)?,
            Scan {} => return Ok(Reply::Submitted(e.scan()?)),
            Start { flow } => e.start_round(flow.as_deref())?,
            Next { budget } => {
                return Ok(Reply::Step(e.next_action(budget)?));
            }
            Authorize { ticket } => e.authorize(&ticket)?,
            Cancel { ticket } => e.cancel_preparation(&ticket)?,
            CanStart { ticket } => return Ok(Reply::Bool(e.can_start(&ticket))),
            Failure {
                ticket,
                uncertain,
                reason,
            } => {
                return Ok(Reply::Bool(
                    e.submission_failure(&ticket, uncertain, reason)?,
                ));
            }
            Settle {
                ticket,
                outcome,
                detail,
            } => e.settle(
                &ticket,
                match outcome {
                    ResultKind::Submitted => Outcome::Submitted,
                    ResultKind::NotStarted => Outcome::NotStarted(detail),
                    ResultKind::Unknown => Outcome::Unknown(detail),
                    ResultKind::Inline => Outcome::Inline(detail),
                },
            )?,
            Halt { value } => e.halt(value),
            Capacity { path, name, value } => e.set_capacity(&path, &name, value)?,
            Report {
                path,
                attempt,
                report,
            } => e.report(&path, attempt, report)?,
            Event {
                source,
                attempt,
                path,
                name,
                value,
            } => e.update(&source, attempt, &path, Update::Event(&name, value))?,
            Meter {
                source,
                attempt,
                path,
                name,
                value,
            } => e.update(&source, attempt, &path, Update::Meter(&name, value))?,
            Clock { path, hour, minute } => e.update_calendar(&path, hour, minute)?,
            Requeue { path } => e.control(&path, Control::Requeue)?,
            Suspend { path } => e.control(&path, Control::Suspend)?,
            Resume { path } => e.control(&path, Control::Resume)?,
            Force {
                path,
                status,
                recursive,
            } => e.control(&path, Control::Force { status, recursive })?,
            Free { path } => e.control(&path, Control::Free(Dependency::All))?,
            Load { flow } => e.load(*flow)?,
            Replace { path, flow } => e.replace(&path, *flow)?,

            LoadMany { flows } => e.load_many(flows)?,
            Delete { path } => e.delete_flow(&path)?,
            AppendChild { path, child } => {
                e.append_child(e.key(&path)?, *child)?;
            }
            ReplaceChild { path, child } => {
                e.replace_child(e.key(&path)?, *child)?;
            }
            DeleteChild { path } => e.delete_child(e.key(&path)?)?,
            Batch { paths, action } => {
                return Ok(Reply::Batch(
                    paths.iter().map(|p| e.control(p, action)).collect(),
                ));
            }
            HaltCause { cause, enabled } => e.set_halt(cause, enabled),
            ResumeService {} => e.resume_service(),
            Shutdown {} => e.begin_shutdown(),
            SetTrigger {
                path,
                text,
                complete,
                parse,
            } => e.set_local_trigger(e.key(&path)?, text, complete, parse)?,
            Evaluate { path, complete } => {
                return Ok(Reply::Bool(e.evaluate_trigger(&path, complete)?));
            }
            Check { path } => return Ok(Reply::Bool(e.check_dependencies(e.key(&path)?)?)),
            Usage { path, name } => {
                let (used, paths) = e.usage(&path, &name)?;
                return Ok(Reply::Usage(
                    used,
                    paths.into_iter().map(String::from).collect(),
                ));
            }
            Inspect { path } => {
                if let Some(p) = &path {
                    e.node(p)?;
                }
                return Ok(Reply::Inspect(path));
            }
        }
        Ok(Reply::Done)
    }
}
