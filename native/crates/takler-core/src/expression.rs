//! Bind the supported trigger grammar once, then read live values by index.
use crate::{Engine, Error, Id, Status, Value, invalid};
use std::cmp::Ordering;

#[derive(Debug)]
pub enum Update<'a> {
    Event(&'a str, bool),
    Meter(&'a str, i64),
}

#[derive(Debug, Clone, PartialEq)]
enum Scalar {
    Number(i64),
    State(Status),
    Other(Value),
    Invalid,
}
impl Scalar {
    fn cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Number(a), Self::Number(b)) => Some(a.cmp(b)),
            (Self::State(a), Self::State(b)) => Some(a.cmp(b)),
            (Self::Other(Value::Float(a)), Self::Number(b)) => a.partial_cmp(&(*b as f64)),
            (Self::Number(a), Self::Other(Value::Float(b))) => (*a as f64).partial_cmp(b),
            (Self::Other(Value::Text(a)), Self::Other(Value::Text(b))) => Some(a.cmp(b)),
            (Self::Other(a), Self::Other(b)) if a == b => Some(Ordering::Equal),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub(super) struct Expression(Term);

#[derive(Debug)]
enum Term {
    State(Id),
    Event(Id, usize),
    Meter(Id, usize),
    Repeat(Id),
    Literal(Scalar),
    Binary(Box<Term>, Op, Box<Term>),
}

#[derive(Debug, Clone, Copy)]
enum Op {
    Or,
    And,
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
}
impl Op {
    fn parse(token: &str) -> Option<(u8, Self)> {
        match token.to_ascii_lowercase().as_str() {
            "or" => Some((1, Self::Or)),
            "and" => Some((2, Self::And)),
            "==" | "eq" => Some((3, Self::Eq)),
            ">=" => Some((3, Self::Ge)),
            ">" => Some((3, Self::Gt)),
            "<=" => Some((3, Self::Le)),
            "<" => Some((3, Self::Lt)),
            "+" => Some((4, Self::Add)),
            _ => None,
        }
    }
}

impl Expression {
    pub(super) fn evaluate(&self, e: &Engine) -> bool {
        self.0.test(e)
    }
}

impl Term {
    fn read(&self, e: &Engine) -> Scalar {
        match self {
            Self::State(i) => Scalar::State(e.nodes[*i].runtime.status),
            Self::Event(i, v) => Scalar::Number(e.nodes[*i].runtime.events[*v].into()),
            Self::Meter(i, v) => Scalar::Number(e.nodes[*i].runtime.meters[*v]),
            Self::Repeat(i) => Scalar::Number(
                e.nodes[*i]
                    .runtime
                    .repeat
                    .as_ref()
                    .expect("bound repeat")
                    .number(),
            ),
            Self::Literal(v) => v.clone(),
            Self::Binary(a, Op::Add, b) => match (a.read(e), b.read(e)) {
                (Scalar::Number(x), Scalar::Number(y)) => {
                    x.checked_add(y).map_or(Scalar::Invalid, Scalar::Number)
                }
                _ => Scalar::Invalid,
            },
            _ => Scalar::Invalid,
        }
    }
    fn test(&self, e: &Engine) -> bool {
        match self {
            Self::Binary(a, Op::And, b) => a.test(e) && b.test(e),
            Self::Binary(a, Op::Or, b) => a.test(e) || b.test(e),
            Self::Binary(a, op, b) => a.read(e).cmp(&b.read(e)).is_some_and(|c| match op {
                Op::Eq => c.is_eq(),
                Op::Ge => c.is_ge(),
                Op::Gt => c.is_gt(),
                Op::Le => c.is_le(),
                Op::Lt => c.is_lt(),
                _ => false,
            }),
            _ => false,
        }
    }
}

fn tokens(mut text: &str) -> Vec<&str> {
    let mut result = Vec::new();
    while !text.is_empty() {
        text = text.trim_start();
        if text.is_empty() {
            break;
        }
        let n = if text.starts_with("==") || text.starts_with(">=") || text.starts_with("<=") {
            2
        } else if text.starts_with(['<', '>', '=', '+', '(', ')']) {
            1
        } else {
            text.find(|c: char| c.is_whitespace() || "<>+=()".contains(c))
                .unwrap_or(text.len())
        };
        result.push(&text[..n]);
        text = &text[n..];
    }
    result
}

impl Engine {
    fn atom(&self, owner: Id, token: &str) -> Result<Term, Error> {
        let bad = || invalid(&self.nodes[owner].path, "unsupported_trigger");
        if !token.starts_with(['/', '.']) {
            let v = match token.to_ascii_lowercase().as_str() {
                "complete" => Scalar::State(Status::Complete),
                "aborted" => Scalar::State(Status::Aborted),
                "active" => Scalar::State(Status::Active),
                "set" => Scalar::Number(1),
                "unset" => Scalar::Number(0),
                _ => Scalar::Number(token.parse().map_err(|_| bad())?),
            };
            return Ok(Term::Literal(v));
        }
        let Some((path, name)) = token.split_once(':') else {
            return Ok(Term::State(self.resolve(owner, token)?));
        };
        let id = self.resolve(owner, path)?;
        let spec = &self.nodes[id].spec;
        if let Some(i) = spec.events.iter().position(|x| x.name == name) {
            return Ok(Term::Event(id, i));
        }
        if let Some(i) = spec.meters.iter().position(|x| x.name == name) {
            return Ok(Term::Meter(id, i));
        }
        if let Some(p) = spec.user_parameters.iter().find(|p| p.name == name) {
            return Ok(Term::Literal(match &p.value {
                Value::Bool(b) => Scalar::Number((*b).into()),
                Value::Integer(n) => Scalar::Number(*n),
                v => Scalar::Other(v.clone()),
            }));
        }
        if self.nodes[id]
            .runtime
            .repeat
            .as_ref()
            .is_some_and(|r| r.name == name)
        {
            return Ok(Term::Repeat(id));
        }
        Err(invalid(&self.nodes[owner].path, "unresolved_reference"))
    }

    fn parse(&self, owner: Id, t: &mut &[&str], min: u8, depth: usize) -> Result<Term, Error> {
        let bad = || invalid(&self.nodes[owner].path, "unsupported_trigger");
        if depth > 64 {
            return Err(bad());
        }
        let mut left = match t.split_off_first().ok_or_else(bad)? {
            &"(" => {
                let sub = self.parse(owner, t, 0, depth + 1)?;
                if t.split_off_first() != Some(&")") {
                    return Err(bad());
                }
                sub
            }
            token => self.atom(owner, token)?,
        };
        while let Some((precedence, op)) = t.first().and_then(|s| Op::parse(s)) {
            if precedence < min {
                break;
            }
            t.split_off_first();
            let right = self.parse(owner, t, precedence + 1, depth + 1)?;
            left = Term::Binary(Box::new(left), op, Box::new(right));
        }
        Ok(left)
    }

    pub(super) fn compile(
        &self,
        owner: Id,
        text: Option<&str>,
    ) -> Result<Option<Expression>, Error> {
        let Some(text) = text else { return Ok(None) };
        let parts = tokens(text);
        let mut t = parts.as_slice();
        let bad = || invalid(&self.nodes[owner].path, "unsupported_trigger");
        if t.len() > 1024 {
            return Err(bad());
        }
        let term = self.parse(owner, &mut t, 0, 0)?;
        if !t.is_empty()
            || !matches!(
                term,
                Term::Binary(
                    _,
                    Op::Eq | Op::Ge | Op::Gt | Op::Le | Op::Lt | Op::And | Op::Or,
                    _
                )
            )
        {
            return Err(bad());
        }
        Ok(Some(Expression(term)))
    }

    pub fn update(
        &mut self,
        source: &str,
        attempt: u64,
        target: &str,
        value: Update<'_>,
    ) -> Result<(), Error> {
        let s = self.node(source)?;
        let target_id = self.id(target)?;
        if s.flow != self.nodes[target_id].flow
            || !s.runtime.status.holds_resources()
            || s.runtime.execution.attempt != Some(attempt)
        {
            return Err(Error::AttemptMismatch);
        }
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
        self.mark(target_id, crate::Fields::RUNTIME);
        Ok(())
    }
}
