//! Private batch transport for trusted in-process Python builders. Public
//! definition input still passes through the strict host registry and schema.
use crate::{exception, invalid};
use pyo3::prelude::*;
use serde::Deserialize;
use takler_core::{Definition, Engine, Error, NodeKey};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Layout {
    definition: Definition,
    deferred: Vec<(usize, bool, String)>,
}

#[pyclass(module = "takler_core_native")]
pub struct LiveCore {
    pub(super) engine: Engine,
    pub(super) keys: Vec<NodeKey>,
    pub(super) calls: u64,
    pub(super) input_bytes: u64,
    pub(super) output_bytes: u64,
}

impl LiveCore {
    fn from_layout(layout: Layout, bytes: usize) -> Result<Self, Error> {
        let mut engine = Engine::from_builder(layout.definition)?;
        let keys: Vec<_> = engine
            .nodes()
            .map(|n| engine.key(n.path()))
            .collect::<Result<_, _>>()?;
        for (index, complete, text) in layout.deferred {
            let key = *keys
                .get(index)
                .ok_or(Error::State("invalid expression owner"))?;
            engine.set_local_trigger(key, Some(text), complete, false)?;
        }
        engine.commit();
        Ok(Self {
            engine,
            keys,
            calls: 1,
            input_bytes: bytes as u64,
            output_bytes: 0,
        })
    }

    pub(super) fn key(&self, index: usize) -> PyResult<NodeKey> {
        self.keys
            .get(index)
            .copied()
            .ok_or_else(|| exception(Error::State("stale node reference")))
    }
}

#[pymethods]
impl LiveCore {
    #[new]
    fn new(py: Python<'_>, raw: &[u8]) -> PyResult<Self> {
        py.detach(|| {
            let layout = serde_json::from_slice(raw).map_err(invalid)?;
            Self::from_layout(layout, raw.len()).map_err(exception)
        })
    }

    fn paths(&mut self) -> Vec<String> {
        self.calls += 1;
        let paths: Vec<_> = self
            .engine
            .nodes()
            .map(|node| node.path().to_owned())
            .collect();
        self.output_bytes += paths.iter().map(|p| p.len() as u64).sum::<u64>();
        paths
    }

    fn ready(&mut self, index: usize) -> PyResult<bool> {
        self.calls += 1;
        self.engine.can_reserve(self.key(index)?).map_err(exception)
    }

    fn evaluate(&mut self, index: usize, complete: bool) -> PyResult<bool> {
        self.calls += 1;
        let key = self.key(index)?;
        let path = self.engine.lookup(key).map_err(exception)?.path();
        self.engine
            .evaluate_trigger(path, complete)
            .map_err(exception)
    }

    fn counts(&self) -> (u64, u64, u64) {
        (self.calls, self.input_bytes, self.output_bytes)
    }
}
