//! Indexed trigger reads. Simple comparisons take no evaluation stack.
use crate::{
    Engine, Source, Status, Value,
    expression::{Expression, Term},
    syntax::Operator as Op,
};
use num_bigint::BigInt;
use num_traits::{FromPrimitive, ToPrimitive};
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
    Large(Cow<'a, BigInt>),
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

// Compare integral values without rounding them through a double. In
// particular a Python integer just above 2^53 is not equal to its f64 cast.
fn cmp_float(a: &BigInt, b: f64) -> Option<Ordering> {
    if b.is_infinite() {
        return 0.0_f64.partial_cmp(&b);
    }
    let integer = BigInt::from_f64(b)?;
    Some(
        a.cmp(&integer)
            .then_with(|| 0.0_f64.partial_cmp(&b.fract()).unwrap()),
    )
}

impl Scalar<'_> {
    fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Number(a), Self::Number(b)) => Some(a.cmp(b)),
            (Self::Large(a), Self::Large(b)) => Some(a.cmp(b)),
            (Self::Number(a), Self::Large(b)) => Some(BigInt::from(*a).cmp(b)),
            (Self::Large(a), Self::Number(b)) => Some(a.as_ref().cmp(&BigInt::from(*b))),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b),
            (Self::Number(a), Self::Float(b)) => cmp_float(&BigInt::from(*a), *b),
            (Self::Float(a), Self::Number(b)) => {
                cmp_float(&BigInt::from(*b), *a).map(Ordering::reverse)
            }
            (Self::Large(a), Self::Float(b)) => cmp_float(a, *b),
            (Self::Float(a), Self::Large(b)) => cmp_float(b, *a).map(Ordering::reverse),
            (Self::Text(a), Self::Text(b)) => Some(a.cmp(b)),
            (Self::State(a), Self::State(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    fn plus(self, other: Self) -> Result<Self, EvaluationError> {
        Ok(match (self, other) {
            (Self::Number(a), Self::Number(b)) => match a.checked_add(b) {
                Some(sum) => Self::Number(sum),
                None => Self::Large(Cow::Owned(BigInt::from(a) + b)),
            },
            (Self::Large(a), Self::Large(b)) => Self::Large(Cow::Owned(a.as_ref() + b.as_ref())),
            (Self::Number(a), Self::Large(b)) | (Self::Large(b), Self::Number(a)) => {
                Self::Large(Cow::Owned(b.as_ref() + a))
            }
            (Self::Float(a), Self::Large(b)) | (Self::Large(b), Self::Float(a)) => {
                let b = b
                    .to_f64()
                    .filter(|x| x.is_finite())
                    .ok_or(EvaluationError::OverflowError)?;
                Self::Float(a + b)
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

impl Engine {
    pub fn evaluate_trigger(&self, path: &str, complete: bool) -> Result<bool, crate::Error> {
        self.test_trigger(self.id(path)?, complete)
    }

    pub(super) fn test_trigger(&self, id: crate::Id, complete: bool) -> Result<bool, crate::Error> {
        let Some(expr) = self.resolve_trigger(id, complete)? else {
            return Ok(!complete);
        };
        let n = &self.nodes[id];
        let free = if complete {
            n.runtime.free_complete_trigger
        } else {
            n.runtime.free_trigger
        };
        if free {
            return Ok(true);
        }
        expr.test(self).map_err(|error| crate::Error::Evaluation {
            path: n.path.clone(),
            error,
        })
    }
}

impl Expression {
    fn atom<'a>(&'a self, e: &'a Engine, index: usize) -> Result<Scalar<'a>, EvaluationError> {
        Ok(match &self.terms[index] {
            Term::State(s) => Scalar::State(*s),
            Term::Integer(v) => Scalar::Number(*v),
            Term::LargeInteger(v) => Scalar::Large(Cow::Borrowed(v)),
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
