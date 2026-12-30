//! Data accepted by the service owner. Installation, worker grants and local
//! command exit are deliberately absent from the management protocol.

use crate::{Document, Implementation, MAX_PAYLOAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use takler_core::Error;

pub(crate) const RESULT_SIZE: Error = Error::State("task result exceeds 64 KiB");

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Handle {
    pub path: String,
    pub generation: String,
    pub run: u64,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub run: Handle,
    pub path: String,
    pub attempt: u64,
    pub attempt_id: String,
    pub task_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Decision {
    Cancel {
        target: Box<Target>,
        reason: String,
        dispatch: bool,
    },
    Resolve {
        target: Box<Target>,
        evidence: String,
        outcome: Progress,
    },
    Confirm {},
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Intervention {
    pub operation: String,
    pub manifest: String,
    pub decision: Decision,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WatchRead {
    Poll {
        after: Option<String>,
    },
    Page {
        batch: String,
        start: usize,
        limit: usize,
    },
    Detail {
        batch: String,
        path: String,
        start: usize,
        limit: usize,
    },
    Ack {
        batch: String,
    },
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Capabilities {
        tasks: Vec<Implementation>,
    },
    Status {},
    Ping {},
    Diagnostics {
        after: u64,
        limit: usize,
    },
    Inspect {
        path: String,
    },
    GetParameter {
        path: String,
        name: String,
        inherit: bool,
        expected: Option<Handle>,
    },
    SetParameter {
        path: String,
        name: String,
        value: takler_core::Value,
        expected: Handle,
    },
    OpenSnapshot {
        scope: Option<Handle>,
        ttl_ms: u64,
        #[serde(default)]
        parameters: Vec<String>,
    },
    OpenExport {
        scope: Option<Handle>,
        ttl_ms: u64,
        #[serde(default)]
        parameters: Vec<String>,
    },
    ExportChunk {
        token: String,
        start: Option<usize>,
    },
    CancelExport {
        token: String,
    },
    SnapshotDetail {
        token: String,
        path: String,
        start: usize,
        limit: usize,
    },
    SnapshotPage {
        token: String,
        start: usize,
        limit: usize,
    },
    CloseSnapshot {
        token: String,
    },
    OpenWatch {
        scope: Option<Handle>,
        ttl_ms: u64,
        #[serde(default)]
        parameters: Vec<String>,
        max_paths: usize,
    },
    Watch {
        token: String,
        read: WatchRead,
    },
    CloseWatch {
        token: String,
    },
    Load {
        document: Box<Document>,
        #[serde(default)]
        replace: Option<Handle>,
    },
    LoadMany {
        documents: Vec<Document>,
    },
    Begin {
        definition: Handle,
        #[serde(default)]
        delay_ms: u64,
        #[serde(default)]
        force: bool,
    },
    BeginMany {
        definitions: Vec<Handle>,
        #[serde(default)]
        delay_ms: u64,
        #[serde(default)]
        force: bool,
    },
    Result {
        run: Handle,
    },
    Cancel {
        run: Handle,
    },
    Reconcile {
        run: Handle,
        attempt: u64,
        attempt_id: String,
        evidence: String,
        outcome: Progress,
    },
    Suspend {
        path: String,
        expected: Option<Handle>,
    },
    Resume {
        path: String,
        expected: Option<Handle>,
    },
    SetEvent {
        path: String,
        expected: Option<Handle>,
        name: String,
        value: bool,
    },
    SetMeter {
        path: String,
        expected: Option<Handle>,
        name: String,
        value: i64,
    },
    Requeue {
        path: String,
        expected: Handle,
    },
    RunTask {
        path: String,
        expected: Handle,
    },
    Force {
        path: String,
        expected: Handle,
        state: takler_core::Status,
        #[serde(default)]
        recursive: bool,
    },
    FreeDep {
        path: String,
        expected: Handle,
        dependency: takler_core::Dependency,
    },
    Halt {},
    Restart {},
    Checkpoint {},
    RecoveryCapabilities {},
    RecoveryInspect {
        start: usize,
        limit: usize,
        manifest: Option<String>,
    },
    RecoveryOperation {
        operation: String,
    },
    RecoveryApply {
        change: Box<Intervention>,
    },
    RecoveryDelivered {
        operation: String,
    },
    FinishRecovery {
        confirmation: Option<String>,
    },
}

impl Request {
    /// None denotes a path-only operation or a command with its own handle.
    pub(crate) fn guarded_target(&self) -> Option<(&str, &Handle)> {
        use Request::*;
        match self {
            SetParameter { path, expected, .. } => Some((path, expected)),
            GetParameter { path, expected, .. }
            | Suspend { path, expected }
            | Resume { path, expected }
            | SetEvent { path, expected, .. }
            | SetMeter { path, expected, .. } => expected.as_ref().map(|h| (path.as_str(), h)),
            _ => None,
        }
    }

    pub(crate) fn is_read(&self) -> bool {
        matches!(
            self,
            Self::Capabilities { .. }
                | Self::RecoveryCapabilities {}
                | Self::RecoveryOperation { .. }
                | Self::RecoveryInspect { .. }
                | Self::Status {}
                | Self::Ping {}
                | Self::Diagnostics { .. }
                | Self::Inspect { .. }
                | Self::GetParameter { .. }
                | Self::Result { .. }
                | Self::OpenExport { .. }
                | Self::ExportChunk { .. }
                | Self::CancelExport { .. }
                | Self::OpenSnapshot { .. }
                | Self::SnapshotPage { .. }
                | Self::SnapshotDetail { .. }
                | Self::CloseSnapshot { .. }
                | Self::OpenWatch { .. }
                | Self::Watch { .. }
                | Self::CloseWatch { .. }
        )
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Progress {
    Init {
        task_id: String,
    },
    Event {
        name: String,
        value: bool,
    },
    Meter {
        name: String,
        value: i64,
    },
    Complete {
        #[serde(default)]
        result: Value,
    },
    Abort {
        reason: String,
    },
    /// A TaskRef can be resolved on a different interpreter from the builder.
    InvalidInput {
        reason: String,
    },
    /// The callback already returned. Re-executing it could duplicate writes.
    InvalidResult {
        reason: String,
    },
}

impl Progress {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        match self {
            Self::Init { task_id } if task_id.is_empty() || task_id.len() > 256 => {
                Err(Error::State("invalid task id"))
            }
            Self::Abort { reason }
            | Self::InvalidResult { reason }
            | Self::InvalidInput { reason }
                if reason.is_empty() || reason.len() > 4096 =>
            {
                Err(Error::State("invalid abort reason"))
            }
            Self::Complete { result }
                if serde_json::to_vec(result).map_or(true, |v| v.len() > MAX_PAYLOAD) =>
            {
                Err(RESULT_SIZE)
            }
            _ => Ok(()),
        }
    }
}
