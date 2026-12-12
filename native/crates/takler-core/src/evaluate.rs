//! Indexed trigger reads. Simple comparisons take no evaluation stack.
use crate::{
    Engine, Source, Status, Value,
    expression::{Expression, Term},
    syntax::Operator as Op,
};
use std::{borrow::Cow, cmp::Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvaluationError {
    TypeError,
    NotImplementedError,
    OverflowError,
}

#[derive(Debug)]
enum Scalar<'a> {
    Number(i128),
    Large(&'a str),
    Float(f64),
    Text(Cow<'a, str>),
    State(Status),
    Null,
}

impl<'a> From<&'a Value> for Scalar<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::Integer(v) => Self::Number((*v).into()),
            Value::Unsigned(v) => Self::Number((*v).into()),
            Value::Bool(v) => Self::Number((*v).into()),
            Value::Text(v) => Self::Text(Cow::Borrowed(v)),
            Value::Float(v) => Self::Float(*v),
            Value::Null => Self::Null,
        }
    }
}

impl Scalar<'_> {
    fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Number(a), Self::Number(b)) => Some(a.cmp(b)),
            (Self::Large(a), Self::Large(b)) => Some(a.len().cmp(&b.len()).then_with(|| a.cmp(b))),
            (Self::Number(_), Self::Large(_)) => Some(Ordering::Less),
            (Self::Large(_), Self::Number(_)) => Some(Ordering::Greater),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b),
            (Self::Number(a), Self::Float(b)) => (*a as f64).partial_cmp(b),
            (Self::Float(a), Self::Number(b)) => a.partial_cmp(&(*b as f64)),
            (Self::Text(a), Self::Text(b)) => Some(a.cmp(b)),
            (Self::State(a), Self::State(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    fn plus(self, other: Self) -> Result<Self, EvaluationError> {
        Ok(match (self, other) {
            (Self::Number(a), Self::Number(b)) => {
                Self::Number(a.checked_add(b).ok_or(EvaluationError::OverflowError)?)
            }
            (Self::Text(a), Self::Text(b)) => Self::Text(Cow::Owned(a.into_owned() + &b)),
            (Self::Float(a), Self::Float(b)) => Self::Float(a + b),
            (Self::Number(a), Self::Float(b)) | (Self::Float(b), Self::Number(a)) => {
                Self::Float(a as f64 + b)
            }
            _ => return Err(EvaluationError::TypeError),
        })
    }
}

impl Expression {
    fn atom<'a>(&'a self, e: &'a Engine, index: usize) -> Result<Scalar<'a>, EvaluationError> {
        Ok(match &self.terms[index] {
            Term::State(s) => Scalar::State(*s),
            Term::Integer(v) => Scalar::Number(*v),
            Term::LargeInteger(v) => Scalar::Large(v),
            Term::Binary(..) => return Err(EvaluationError::NotImplementedError),
            Term::Reference(id, source) => {
                let n = &e.nodes[*id];
                match source {
                    Source::Status => Scalar::State(n.status()),
                    Source::Event(i) => Scalar::Number(n.runtime.events[*i].into()),
                    Source::Meter(i) => Scalar::Number(n.runtime.meters[*i].into()),
                    Source::Parameter(i) => (&n.spec.user_parameters[*i].value).into(),
                    Source::Repeat => {
                        Scalar::Number(n.runtime.repeat_value().expect("bound repeat").into())
                    }
                    Source::Generated("TAKLER_PASS") => n
                        .runtime
                        .execution
                        .details
                        .as_ref()
                        .and_then(|d| d.password.as_ref())
                        .map(|p| Scalar::Text(p.expose().into()))
                        .unwrap_or(Scalar::Null),
                    Source::Generated(name) => n
                        .runtime
                        .generated
                        .get(name)
                        .map(Scalar::from)
                        .unwrap_or(Scalar::Null),
                }
            }
        })
    }

    fn read<'a>(&'a self, e: &'a Engine, mut index: usize) -> Result<Scalar<'a>, EvaluationError> {
        let mut stack = Vec::new();
        loop {
            while let Term::Binary(a, Op::Add, b) = self.terms[index] {
                stack.push((b, None::<Scalar>));
                index = a;
            }
            let mut v = self.atom(e, index)?;
            loop {
                match stack.pop() {
                    None => return Ok(v),
                    Some((b, None)) => {
                        stack.push((b, Some(v)));
                        index = b;
                        break;
                    }
                    Some((_, Some(a))) => v = a.plus(v)?,
                }
            }
        }
    }

    pub(super) fn test(&self, e: &Engine) -> Result<bool, EvaluationError> {
        let mut index = self.terms.len() - 1;
        let mut pending = Vec::new();
        loop {
            let Term::Binary(left, op, right) = self.terms[index] else {
                return Err(EvaluationError::NotImplementedError);
            };
            match op {
                Op::And | Op::Or => {
                    pending.push((op, right));
                    index = left;
                    continue;
                }
                Op::Add => return Err(EvaluationError::NotImplementedError),
                _ => {}
            }
            let a = self.read(e, left)?;
            let b = self.read(e, right)?;
            let ordering = a.compare(&b);
            let result = if op == Op::Eq {
                ordering == Some(Ordering::Equal) || matches!((a, b), (Scalar::Null, Scalar::Null))
            } else {
                let order = ordering.ok_or(EvaluationError::TypeError)?;
                match op {
                    Op::Ge => order.is_ge(),
                    Op::Gt => order.is_gt(),
                    Op::Le => order.is_le(),
                    Op::Lt => order.is_lt(),
                    _ => unreachable!(),
                }
            };
            loop {
                let Some((op, next)) = pending.pop() else {
                    return Ok(result);
                };
                if result == (op == Op::And) {
                    index = next;
                    break;
                }
            }
        }
    }
}
