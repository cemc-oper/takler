//! One configured command per grant. A command exit never fabricates a
//! business report. Templates and secrets are local to this service.
use crate::{Channel, CommandExit, CommandReceipt, Endpoint, Implementation, Work};
use nix::sys::signal::{Signal, killpg};
use nix::unistd::{Pid, Uid};
use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread::{Builder, JoinHandle, sleep};
use std::time::{Duration, Instant};
use takler_core::Error;

impl CommandReceipt {
    fn failed(phase: &str, duration: Duration) -> Self {
        Self {
            failure: Some(phase.to_owned()),
            prepare_us: duration.as_micros() as u64,
            ..CommandExit::NotStarted.into()
        }
    }
}

#[derive(PartialEq, Eq)]
pub struct ShellTemplate {
    pub script: String,
    pub job_cmd: String,
    pub environment: BTreeMap<String, String>,
    pub timeout: Duration,
}

impl ShellTemplate {
    fn validate(&self) -> Result<(), Error> {
        if self.timeout.is_zero()
            || self.timeout > Duration::from_secs(86_400)
            || self.script.trim().is_empty()
            || self.script.len() > 4 * 1024 * 1024
            || self.script.contains('\0')
            || self.job_cmd.trim().is_empty()
            || self.job_cmd.len() > 64 * 1024
            || self.job_cmd.contains('\0')
            || self.environment.iter().any(|(name, value)| {
                name.is_empty()
                    || name.starts_with("TAKLER_")
                    || name.contains(['=', '\0'])
                    || value.contains('\0')
            })
        {
            return Err(Error::State("invalid shell template"));
        }
        Ok(())
    }
}

type Registry = Mutex<BTreeMap<String, Arc<ShellTemplate>>>;

struct Context {
    address: SocketAddr,
    directory: PathBuf,
    python: PathBuf,
    templates: Registry,
    stopping: AtomicBool,
}

pub struct ShellPool {
    endpoint: Endpoint,
    context: Arc<Context>,
    workers: Vec<JoinHandle<()>>,
}

impl ShellPool {
    pub fn start(
        endpoint: Endpoint,
        address: SocketAddr,
        directory: &Path,
        python: PathBuf,
        count: usize,
    ) -> Result<Self, Error> {
        let directory = private_directory(directory)?;
        if !address.ip().is_loopback() || !(1..=64).contains(&count) || !python.is_absolute() {
            return Err(Error::State("invalid shell executor configuration"));
        }
        let context = Arc::new(Context {
            address,
            directory,
            python,
            templates: Mutex::default(),
            stopping: AtomicBool::default(),
        });
        let mut pool = Self {
            endpoint,
            context,
            workers: Vec::new(),
        };
        for n in 0..count {
            let c = pool.context.clone();
            let client = pool.endpoint.clone();
            let worker = Builder::new()
                .name(format!("takler-shell-{n}"))
                .spawn(move || c.run(client))
                .map_err(|_| Error::State("cannot start shell worker"))?;
            pool.workers.push(worker);
        }
        Ok(pool)
    }

    pub fn register(
        &self,
        implementation: Implementation,
        ephemeral: bool,
        template: ShellTemplate,
    ) -> Result<(), Error> {
        template.validate()?;
        let mut registry = self
            .context
            .templates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let key = implementation.key();
        if let Some(previous) = registry.get(&key)
            && **previous != template
        {
            return Err(Error::State("conflicting shell template"));
        }
        // A concurrent load may resolve the key as soon as the owner accepts
        // it. Keep the registry locked until the worker can find the template.
        self.endpoint
            .register(implementation, Channel::Shell, ephemeral)?;
        registry.entry(key).or_insert_with(|| Arc::new(template));
        Ok(())
    }

    /// Keep the same lock order as registration. A worker's Arc, if any,
    /// stays valid even after an idle definition has been replaced.
    pub fn prune_tasks(&self, pinned: Vec<Implementation>) -> Result<Vec<String>, Error> {
        let mut registry = self
            .context
            .templates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let retired = self.endpoint.prune_tasks(pinned)?;
        for key in &retired {
            registry.remove(key);
        }
        Ok(retired)
    }
}

impl Drop for ShellPool {
    fn drop(&mut self) {
        self.context.stopping.store(true, Ordering::Release);
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn private_directory(directory: &Path) -> Result<PathBuf, Error> {
    let invalid = || Error::State("expected a private shell job directory");
    let meta = fs::symlink_metadata(directory).map_err(|_| invalid())?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 || meta.uid() != Uid::effective().as_raw() {
        return Err(invalid());
    }
    directory.canonicalize().map_err(|_| invalid())
}

impl Context {
    fn run(&self, client: Endpoint) {
        while !self.stopping.load(Ordering::Acquire) {
            let work = match client.take(Channel::Shell, Duration::from_millis(250)) {
                Ok(Some(work)) => work,
                Ok(None) => continue,
                Err(_) => return,
            };
            let receipt = self.submit(&client, &work);
            if client.command_receipt(work.notice, receipt).is_err() {
                return;
            }
        }
    }

    fn submit(&self, client: &Endpoint, work: &Work) -> crate::CommandReceipt {
        let started = Instant::now();
        let template = self
            .templates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&work.implementation)
            .cloned();
        let Some(template) = template else {
            return crate::CommandReceipt::failed("template", started.elapsed());
        };
        let Ok(mut command) = self.prepare(work, &template) else {
            return crate::CommandReceipt::failed("prepare", started.elapsed());
        };
        if self.stopping.load(Ordering::Acquire)
            || client.cancelled(work.notice.attempt).unwrap_or(true)
        {
            return crate::CommandReceipt::failed("cancelled", started.elapsed());
        }
        let prepared = started.elapsed();
        let Ok(mut child) = command.spawn() else {
            return crate::CommandReceipt::failed("spawn", started.elapsed());
        };
        let (outcome, code, failure) = self.wait(&mut child, template.timeout);
        crate::CommandReceipt {
            outcome,
            code,
            failure: failure.map(str::to_owned),
            prepare_us: prepared.as_micros() as u64,
            command_us: (started.elapsed() - prepared).as_micros() as u64,
        }
    }

    fn prepare(&self, work: &Work, template: &ShellTemplate) -> io::Result<Command> {
        // No client-provided node name, parameter or path is interpreted
        // as a file name or substituted into the command text.
        let grant = &work.grant;
        let dir = self.directory.join(&grant.attempt_id);
        DirBuilder::new().mode(0o700).create(&dir)?;
        let job = dir.join("job");
        let output = dir.join("job.out");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(&job)?;
        if !template.script.starts_with("#!") {
            file.write_all(b"#!/bin/sh\n")?;
        }
        file.write_all(template.script.as_bytes())?;
        drop(file);
        let log = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&output)?;
        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg(&template.job_cmd)
            .current_dir(dir)
            .process_group(0)
            .stdin(Stdio::null())
            .stderr(log.try_clone()?)
            .stdout(log)
            .env_clear();
        for name in ["PATH", "HOME", "USER", "LOGNAME", "LANG", "TZ", "TMPDIR"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        command
            .envs(&template.environment)
            .env("TAKLER_PYTHON", &self.python)
            .env("TAKLER_JOB", job)
            .env("TAKLER_JOBOUT", output)
            .env("TAKLER_ADDRESS", self.address.to_string())
            .env("TAKLER_PATH", &grant.ticket.path)
            .env("TAKLER_TRY_NO", grant.ticket.try_no.to_string())
            .env("TAKLER_REPEATS", serde_json::to_string(&work.repeats)?)
            .env("TAKLER_ATTEMPT", work.notice.attempt.to_string())
            .env("TAKLER_ATTEMPT_ID", &grant.attempt_id)
            .env("TAKLER_JOB_PASSWORD", grant.password.expose());
        Ok(command)
    }

    fn wait(
        &self,
        child: &mut Child,
        timeout: Duration,
    ) -> (CommandExit, Option<i32>, Option<&'static str>) {
        let deadline = Instant::now() + timeout;
        let failure = loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    return if status.success() {
                        (CommandExit::Success, status.code(), None)
                    } else {
                        (CommandExit::Unknown, status.code(), Some("exit"))
                    };
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return (CommandExit::Unknown, None, Some("wait")),
                Ok(None) => {}
            }
            if self.stopping.load(Ordering::Acquire) {
                break "shutdown";
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break "timeout";
            }
            sleep(remaining.min(Duration::from_millis(5)));
        };
        // The unreaped leader keeps its process group identity. Never infer
        // that the external system did not accept a job from a local signal.
        if killpg(Pid::from_raw(child.id() as i32), Signal::SIGKILL).is_err() {
            let _ = child.kill();
        }
        let _ = child.wait();
        (CommandExit::Unknown, None, Some(failure))
    }
}
