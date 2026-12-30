//! Bind every reference before publishing a definition. The evaluator keeps
//! arena indices only until the next structural commit.
use crate::syntax::{Ast, Operator, parse_trigger};
use crate::{Engine, Error, Id, Kind, NodeKey, Status, invalid};

#[derive(Debug)]
pub enum Update<'a> {
    Event(&'a str, bool),
    Meter(&'a str, i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Status,
    Event(usize),
    Meter(usize),
    Parameter(usize),
    Generated(&'static str),
    Repeat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Binding {
    pub target: NodeKey,
    pub source: Source,
}

#[derive(Debug)]
pub(super) struct Expression {
    pub(super) terms: Vec<Term>,
}
#[derive(Debug)]
pub(super) enum Term {
    Reference(Id, Source),
    State(Status),
    Integer(i128),
    LargeInteger(num_bigint::BigInt),
    Binary(usize, Operator, usize),
}

impl Expression {
    fn references(&self, engine: &Engine) -> Vec<Binding> {
        self.terms
            .iter()
            .filter_map(|term| match term {
                Term::Reference(id, source) => Some(Binding {
                    target: engine.key_at(*id),
                    source: *source,
                }),
                _ => None,
            })
            .collect()
    }
}

impl Engine {
    pub(super) fn variable_source(&self, id: Id, key: &str) -> Option<Source> {
        let node = &self.nodes[id];
        let spec = &node.spec;
        if let Some(i) = spec.events.iter().position(|x| x.name == key) {
            return Some(Source::Event(i));
        }
        if let Some(i) = spec.meters.iter().position(|x| x.name == key) {
            return Some(Source::Meter(i));
        }
        // Shell job artifacts are resolved by the host at execution time.
        if !(node.kind() == Kind::Shell && matches!(key, "TAKLER_JOB" | "TAKLER_JOBOUT"))
            && let Some(i) = spec.user_parameters.iter().position(|p| p.name == key)
        {
            return Some(Source::Parameter(i));
        }
        let names: &[&'static str] = match node.kind() {
            Kind::Flow => &["DATE", "TIME"],
            Kind::Task => &[
                "TASK",
                "TAKLER_NAME",
                "TAKLER_RID",
                "TAKLER_TRY_NO",
                "TAKLER_ATTEMPT_ID",
                "TAKLER_PASS",
            ],
            Kind::Shell => &[
                "TASK",
                "TAKLER_NAME",
                "TAKLER_RID",
                "TAKLER_TRY_NO",
                "TAKLER_ATTEMPT_ID",
                "TAKLER_PASS",
                "TAKLER_SCRIPT",
                "TAKLER_JOB",
                "TAKLER_JOBOUT",
            ],
            _ => &[],
        };
        if let Some(&name) = names.iter().find(|&&n| n == key) {
            return Some(Source::Generated(name));
        }
        node.runtime
            .repeat
            .as_ref()
            .filter(|r| r.name == key)
            .map(|_| Source::Repeat)
    }

    pub(super) fn compile(
        &self,
        owner: Id,
        text: Option<&str>,
    ) -> Result<Option<Expression>, Error> {
        text.map(|s| self.bind_trigger(owner, s, false)).transpose()
    }

    fn bind_trigger(&self, owner: Id, text: &str, local: bool) -> Result<Expression, Error> {
        let syntax = parse_trigger(text)
            .map_err(|_| invalid(self.nodes[owner].path(), "expression_syntax"))?;
        self.bind_parsed(owner, syntax, local)
    }

    /// Check resolved targets of an already parsed expression without
    /// installing it. Useful for preflight inspection of definition batches.
    pub fn validate_parsed(
        &self,
        owner: NodeKey,
        syntax: crate::syntax::Trigger,
        local: bool,
    ) -> Result<Vec<Binding>, Error> {
        Ok(self
            .bind_parsed(self.slot(owner)?, syntax, local)?
            .references(self))
    }

    fn bind_parsed(
        &self,
        owner: Id,
        syntax: crate::syntax::Trigger,
        local: bool,
    ) -> Result<Expression, Error> {
        let current = &self.nodes[owner];
        let path = current.path();
        let bad = || invalid(path, "unresolved_reference");
        let resolve = |name: &str| -> Result<Id, Error> {
            let id = self.resolve(owner, name)?;
            if (local || !name.starts_with('/')) && current.flow != self.nodes[id].flow {
                return Err(bad());
            }
            Ok(id)
        };
        let mut terms = Vec::with_capacity(syntax.nodes.len());
        for part in syntax.nodes {
            terms.push(match part {
                Ast::Node(name) => Term::Reference(resolve(&name)?, Source::Status),
                Ast::Variable(name, key) => {
                    let id = resolve(&name)?;
                    Term::Reference(id, self.variable_source(id, &key).ok_or_else(bad)?)
                }
                Ast::Status(status) => Term::State(status),
                Ast::Integer(digits) => match digits.parse() {
                    Ok(v) => Term::Integer(v),
                    Err(_) => Term::LargeInteger(
                        digits
                            .parse()
                            .map_err(|_| invalid(path, "expression_syntax"))?,
                    ),
                },
                Ast::Binary(a, op, b) => Term::Binary(a, op, b),
            });
        }
        Ok(Expression { terms })
    }

    /// Replace also inspects as-yet unparsed inbound expressions. A syntax
    /// error on an unrelated existing branch is still deferred.
    pub(super) fn bind_inbound(&self, flow: &str) -> Result<(), Error> {
        let root = self.id(flow)?;
        for (id, n) in self.nodes.iter().enumerate() {
            if n.flow == root {
                continue;
            }
            for (text, cache) in [
                (&n.spec.trigger, &n.trigger),
                (&n.spec.complete_trigger, &n.complete),
            ] {
                let Some(text) = text.as_deref().filter(|_| cache.get().is_none()) else {
                    continue;
                };
                let Ok(parsed) = parse_trigger(text) else {
                    continue;
                };
                let references = parsed.nodes.iter().any(|part| match part {
                    Ast::Node(p) | Ast::Variable(p, _) => {
                        p == flow
                            || p.strip_prefix(flow)
                                .is_some_and(|tail| tail.starts_with('/'))
                    }
                    _ => false,
                });
                if references {
                    let compiled = self.bind_parsed(id, parsed, false)?;
                    cache.get_or_init(|| compiled);
                }
            }
        }
        Ok(())
    }

    /// Local Python parse=True resolves within the owner's own flow. The
    /// definition builder additionally accepts absolute cross-flow references.
    pub fn validate_trigger(
        &self,
        owner: NodeKey,
        text: &str,
        local: bool,
    ) -> Result<Vec<Binding>, Error> {
        Ok(self
            .bind_trigger(self.slot(owner)?, text, local)?
            .references(self))
    }

    /// A local replacement can be deliberately lazy. Parse before assignment
    /// when requested, so syntax and lookup failures leave the old cache intact.
    pub fn set_local_trigger(
        &mut self,
        owner: NodeKey,
        text: Option<String>,
        complete: bool,
        parse: bool,
    ) -> Result<(), Error> {
        self.require_control()?;
        let id = self.slot(owner)?;
        let compiled = text
            .as_deref()
            .filter(|_| parse)
            .map(|s| self.bind_trigger(id, s, true))
            .transpose()?
            .map(std::sync::OnceLock::from)
            .unwrap_or_default();
        let n = &mut self.nodes[id];
        if complete {
            n.spec.complete_trigger = text;
            n.complete = compiled;
            n.runtime.free_complete_trigger = false;
        } else {
            n.spec.trigger = text;
            n.trigger = compiled;
            n.runtime.free_trigger = false;
        }
        self.changed(id, crate::Fields::DEFINITION | crate::Fields::RUNTIME);
        Ok(())
    }

    pub(super) fn resolve_trigger(
        &self,
        id: Id,
        complete: bool,
    ) -> Result<Option<&Expression>, Error> {
        let n = &self.nodes[id];
        let (cache, text) = if complete {
            (&n.complete, &n.spec.complete_trigger)
        } else {
            (&n.trigger, &n.spec.trigger)
        };
        if let Some(text) = text {
            if cache.get().is_none() {
                let compiled = self.bind_trigger(id, text, true)?;
                cache.get_or_init(|| compiled);
            }
            Ok(cache.get())
        } else {
            Ok(None)
        }
    }

    pub fn bindings(&self, path: &str, complete: bool) -> Result<Vec<Binding>, Error> {
        Ok(self
            .resolve_trigger(self.id(path)?, complete)?
            .map(|e| e.references(self))
            .unwrap_or_default())
    }

    /// Direct Expression.set_free/clear_free also apply to the completion
    /// condition. Node.free_dependencies only frees the ordinary condition.
    pub fn set_trigger_free(
        &mut self,
        key: NodeKey,
        complete: bool,
        value: bool,
    ) -> Result<(), Error> {
        self.require_control()?;
        let id = self.slot(key)?;
        let n = &mut self.nodes[id];
        let free = if complete && n.spec.complete_trigger.is_some() {
            &mut n.runtime.free_complete_trigger
        } else if !complete && n.spec.trigger.is_some() {
            &mut n.runtime.free_trigger
        } else {
            return Err(Error::State("missing expression"));
        };
        if *free != value {
            *free = value;
            self.changed(id, crate::Fields::RUNTIME);
        }
        Ok(())
    }

    pub fn update(
        &mut self,
        source: &str,
        attempt: u64,
        target: &str,
        value: Update<'_>,
    ) -> Result<(), Error> {
        self.require_control()?;
        let s = self.node(source)?;
        let target_id = self.id(target)?;
        if self
            .actions()
            .any(|p| p.ticket.path == source && p.prior.is_some())
            || s.flow != self.nodes[target_id].flow
            || !s.runtime.status.holds_resources()
            || s.runtime.execution.attempt != Some(attempt)
        {
            return Err(Error::AttemptMismatch);
        }
        self.write_attribute(self.key_at(target_id), value)
    }

    /// Read a user declaration only. Generated runtime values (including job
    /// credentials) must never be returned by the parameter management API.
    pub fn user_parameter(
        &self,
        key: NodeKey,
        name: &str,
        inherit: bool,
    ) -> Result<&crate::Value, Error> {
        let mut current = Some(self.slot(key)?);
        while let Some(id) = current {
            let n = &self.nodes[id];
            if let Some(p) = n.spec.user_parameters.iter().find(|p| p.name == name) {
                return Ok(&p.value);
            }
            current = n.parent.filter(|_| inherit);
        }
        Err(Error::State("undeclared user parameter"))
    }

    /// Write only at the declaring node. Bound terms keep their original
    /// index and type, and a repeated assignment creates no new revision.
    pub fn set_user_parameter(
        &mut self,
        key: NodeKey,
        name: &str,
        value: crate::Value,
    ) -> Result<(), Error> {
        use crate::Value::*;
        self.require_control()?;
        let id = self.slot(key)?;
        let param = self.nodes[id]
            .spec
            .user_parameters
            .iter_mut()
            .find(|p| p.name == name)
            .ok_or(Error::State("no local declaration for parameter"))?;
        if param.value == value {
            return Ok(());
        }
        match (&param.value, &value) {
            (Integer(_) | Unsigned(_), Integer(_) | Unsigned(_))
            | (Bool(_), Bool(_))
            | (Text(_), Text(_)) => {}
            (Float(_), Float(x)) if x.is_finite() => {}
            _ => return Err(Error::State("parameter type mismatch")),
        }
        param.value = value;
        self.changed(id, crate::Fields::PARAMETERS | crate::Fields::DEFINITION);
        Ok(())
    }

    pub fn write_attribute(&mut self, key: NodeKey, value: Update<'_>) -> Result<(), Error> {
        self.require_control()?;
        self.apply_attribute(key, value)
    }

    pub(super) fn apply_attribute(&mut self, key: NodeKey, value: Update<'_>) -> Result<(), Error> {
        let target_id = self.slot(key)?;
        let node = &mut self.nodes[target_id];
        match value {
            Update::Event(name, v) => {
                let i = node
                    .spec
                    .events
                    .iter()
                    .position(|x| x.name == name)
                    .ok_or_else(|| Error::NotFound(name.into()))?;
                if node.runtime.events[i] == v {
                    return Ok(());
                }
                node.runtime.events[i] = v;
            }
            Update::Meter(name, v) => {
                let i = node
                    .spec
                    .meters
                    .iter()
                    .position(|x| x.name == name)
                    .ok_or_else(|| Error::NotFound(name.into()))?;
                let meter = &node.spec.meters[i];
                if !(meter.min_value..=meter.max_value).contains(&v) {
                    return Err(Error::State("meter out of range"));
                }
                if node.runtime.meters[i] == v {
                    return Ok(());
                }
                node.runtime.meters[i] = v;
            }
        }
        self.changed(target_id, crate::Fields::RUNTIME);
        Ok(())
    }
}
