//! Local service and worker endpoints. No Python objects cross the queue.
use crate::{exception, invalid};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::{sync::Mutex, time::Duration};
use takler_core::{Error, JobPassword};
use takler_runtime::{Channel, Endpoint, Implementation, Listener, MAX_PAYLOAD, Runtime};

use takler_runtime::{ShellPool, ShellTemplate};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    script: String,
    job_cmd: String,
    environment: std::collections::BTreeMap<String, String>,
    timeout_ms: u64,
}

#[pyclass(frozen, module = "takler_core_native")]
pub struct EmbeddedServer {
    runtime: Runtime,
    endpoint: Endpoint,
    listener: Mutex<Option<Listener>>,
    shell: Mutex<Option<ShellPool>>,
    shell_workers: usize,
}

fn bind(endpoint: &Endpoint, addr: &str, token: String) -> Result<Listener, Error> {
    Listener::bind(
        endpoint.clone(),
        addr.parse()
            .map_err(|_| Error::State("invalid listen address"))?,
        JobPassword::new(token),
    )
}

#[pymethods]
impl EmbeddedServer {
    #[new]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (workers=4, listen=None, token=None, shell_workers=0, journal=None, recover=false, checkpoint_bytes=None, expected_journal=None))]
    fn new(
        py: Python<'_>,
        workers: usize,
        listen: Option<String>,
        token: Option<String>,
        shell_workers: usize,
        journal: Option<PathBuf>,
        recover: bool,
        checkpoint_bytes: Option<u64>,
        expected_journal: Option<(String, u64, u64)>,
    ) -> PyResult<Self> {
        py.detach(move || {
            let expected = expected_journal.map(|(instance, generation, position)| {
                takler_runtime::JournalPosition {
                    instance,
                    generation,
                    position,
                }
            });
            let runtime = match journal {
                Some(path) => Runtime::durable_with_options(
                    workers,
                    shell_workers,
                    &path,
                    recover,
                    checkpoint_bytes,
                    expected.as_ref(),
                )?,
                None if expected.is_some() => {
                    return Err(Error::State("expected journal requires recovery"));
                }
                None if checkpoint_bytes.is_some() => {
                    return Err(Error::State("checkpoint_bytes needs a journal directory"));
                }
                None if !recover => Runtime::start(workers, shell_workers)?,
                None => return Err(Error::State("recovery needs a journal directory")),
            };
            let endpoint = runtime.endpoint();
            let listener = match (listen, token) {
                (Some(addr), Some(key)) => Some(bind(&endpoint, &addr, key)?),
                (None, None) => None,
                _ => return Err(Error::State("provide both listen address and token")),
            };
            Ok(Self {
                runtime,
                endpoint,
                listener: Mutex::new(listener),
                shell: Mutex::new(None),
                shell_workers,
            })
        })
        .map_err(exception)
    }

    #[getter]
    fn address(&self, py: Python<'_>) -> Option<String> {
        py.detach(|| {
            self.listener
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map(|l| l.address().to_string())
        })
    }

    fn listen(&self, py: Python<'_>, address: &str, token: String) -> PyResult<()> {
        py.detach(|| {
            let mut listener = self.listener.lock().unwrap_or_else(|e| e.into_inner());
            if listener.is_some() {
                return Err(Error::State("service is already listening"));
            }
            self.endpoint.request(br#"{"op":"status"}"#)?;
            *listener = Some(bind(&self.endpoint, address, token)?);
            Ok(())
        })
        .map_err(exception)
    }

    fn rotate_token(&self, py: Python<'_>, token: String) -> PyResult<()> {
        py.detach(|| {
            let listener = self.listener.lock().unwrap_or_else(|e| e.into_inner());
            listener
                .as_ref()
                .ok_or(Error::State("service is not listening"))?
                .rotate_token(JobPassword::new(token))
        })
        .map_err(exception)
    }

    fn request<'py>(&self, py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = py.detach(|| {
            let response = self.endpoint.request(data).map_err(exception)?;
            serde_json::to_vec(&response).map_err(invalid)
        })?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn wait(&self, py: Python<'_>, epoch: u64, timeout_ms: u64) -> PyResult<u64> {
        py.detach(|| self.endpoint.wait(epoch, Duration::from_millis(timeout_ms)))
            .map_err(exception)
    }

    fn configure_shell(&self, py: Python<'_>, directory: PathBuf, python: PathBuf) -> PyResult<()> {
        py.detach(|| {
            let mut shell = self.shell.lock().unwrap_or_else(|e| e.into_inner());
            if shell.is_some() {
                return Err(Error::State("shell executor already installed"));
            }
            let address = self
                .listener
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .ok_or(Error::State("shell executor needs a listener"))?
                .address();
            *shell = Some(ShellPool::start(
                self.endpoint.clone(),
                address,
                &directory,
                python,
                self.shell_workers,
            )?);
            Ok(())
        })
        .map_err(exception)
    }

    fn register_shell(
        &self,
        py: Python<'_>,
        type_id: String,
        version: u32,
        ephemeral: bool,
        raw: &[u8],
    ) -> PyResult<()> {
        py.detach(|| {
            let settings: Settings = serde_json::from_slice(raw).map_err(invalid)?;
            let template = ShellTemplate {
                script: settings.script,
                job_cmd: settings.job_cmd,
                environment: settings.environment,
                timeout: Duration::from_millis(settings.timeout_ms),
            };
            self.shell
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .ok_or_else(|| PyValueError::new_err("missing shell executor"))?
                .register(Implementation { type_id, version }, ephemeral, template)
                .map_err(exception)
        })
    }

    fn prune_tasks(&self, py: Python<'_>, pinned: Vec<(String, u32)>) -> PyResult<Vec<String>> {
        py.detach(|| {
            let keep = pinned
                .into_iter()
                .map(|(type_id, version)| Implementation { type_id, version })
                .collect();
            let shell = self.shell.lock().unwrap_or_else(|e| e.into_inner());
            match shell.as_ref() {
                Some(pool) => pool.prune_tasks(keep),
                None => self.endpoint.prune_tasks(keep),
            }
        })
        .map_err(exception)
    }

    fn register_python(
        &self,
        py: Python<'_>,
        type_id: String,
        version: u32,
        ephemeral: bool,
    ) -> PyResult<()> {
        py.detach(|| {
            self.endpoint.register(
                Implementation { type_id, version },
                Channel::Python,
                ephemeral,
            )
        })
        .map_err(exception)
    }

    fn take<'py>(&self, py: Python<'py>, timeout_ms: u64) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let bytes = py.detach(|| -> PyResult<_> {
            let Some(work) = self
                .endpoint
                .take(Channel::Python, Duration::from_millis(timeout_ms))
                .map_err(exception)?
            else {
                return Ok(None);
            };
            let inputs: Value = serde_json::from_slice(&work.inputs).map_err(invalid)?;
            let grant = work.grant;
            let data = json!({
                "attempt":work.notice.attempt,
                "attempt_id":grant.attempt_id,
                "generation":grant.generation,
                "path":grant.ticket.path,
                "try_no":grant.ticket.try_no,
                "repeats":work.repeats,
                "password":grant.password.expose(),
                "key":work.implementation,
                "inputs":inputs
            });
            serde_json::to_vec(&data).map(Some).map_err(invalid)
        })?;
        Ok(bytes.map(|v| PyBytes::new(py, &v)))
    }

    fn progress(
        &self,
        py: Python<'_>,
        attempt: u64,
        password: String,
        data: &[u8],
    ) -> PyResult<()> {
        if data.len() > MAX_PAYLOAD + 4096 {
            return Err(PyValueError::new_err("task feedback is too large"));
        }
        py.detach(|| {
            let progress = serde_json::from_slice(data).map_err(invalid)?;
            self.endpoint
                .progress(attempt, JobPassword::new(password), progress)
                .map(drop)
                .map_err(exception)
        })
    }

    fn cancelled(&self, py: Python<'_>, attempt: u64) -> PyResult<bool> {
        py.detach(|| self.endpoint.cancelled(attempt))
            .map_err(exception)
    }

    #[pyo3(signature = (*, park=false))]
    fn close(&self, py: Python<'_>, park: bool) -> PyResult<()> {
        py.detach(|| {
            if park {
                self.runtime.park()?;
            } else {
                self.runtime.close()?;
            }
            self.shell.lock().unwrap_or_else(|e| e.into_inner()).take();
            self.listener
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            Ok(())
        })
        .map_err(exception)
    }
}
