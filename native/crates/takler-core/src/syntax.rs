//! Python's trigger grammar. Frames avoid recursion for nested parentheses,
//! and postorder indices keep both binding and destruction stack independent.
use crate::Status;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operator {
    Or,
    And,
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Ast {
    Node(String),
    Variable(String, String),
    Status(Status),
    /// Unsigned decimal digits after the Python int conversion.
    Integer(String),
    Binary(usize, Operator, usize),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Trigger {
    pub nodes: Vec<Ast>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyntaxError {
    pub expression: String,
    pub line: Option<usize>,
    pub column: Option<usize>,
}

#[derive(Default)]
struct Frame {
    disjunction: Option<usize>,
    conjunction: Option<usize>,
    binary: Option<(usize, Operator)>,
}

struct Parser<'a> {
    source: &'a str,
    pos: usize,
    nodes: Vec<Ast>,
    invalid_number: bool,
}

pub fn parse_trigger(source: &str) -> Result<Trigger, SyntaxError> {
    Parser {
        source,
        pos: 0,
        nodes: Vec::new(),
        invalid_number: false,
    }
    .parse()
}

fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\x0c' | b'\r' | b'\n')
}

fn keyword(text: &str, word: &str) -> bool {
    text.get(..word.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(word))
}

impl<'a> Parser<'a> {
    fn rest(&self) -> &'a str {
        &self.source[self.pos..]
    }
    fn byte(&self) -> Option<u8> {
        self.source.as_bytes().get(self.pos).copied()
    }
    fn spaces(&mut self) {
        while self.byte().is_some_and(is_space) {
            self.pos += 1;
        }
    }
    fn take(&mut self, word: &str) -> bool {
        self.spaces();
        if keyword(self.rest(), word) {
            self.pos += word.len();
            true
        } else {
            false
        }
    }
    fn error(&self) -> SyntaxError {
        let before = &self.source[..self.pos];
        let known = self.pos != self.source.len();
        SyntaxError {
            expression: self.source.to_owned(),
            line: known.then(|| before.bytes().filter(|&b| b == b'\n').count() + 1),
            column: known.then(|| {
                before
                    .rsplit('\n')
                    .next()
                    .unwrap_or_default()
                    .chars()
                    .count()
                    + 1
            }),
        }
    }
    fn push(&mut self, part: Ast) -> usize {
        self.nodes.push(part);
        self.nodes.len() - 1
    }

    fn parse(mut self) -> Result<Trigger, SyntaxError> {
        let mut frame = Frame::default();
        let mut outer = Vec::new();
        'operand: loop {
            if self.take("(") {
                outer.push(std::mem::take(&mut frame));
                continue;
            }
            let rhs = frame.binary.is_some_and(|(_, op)| op != Operator::Add);
            let atom = if rhs {
                self.rhs()?
            } else {
                self.path(frame.binary.is_none())?
            };
            let mut value = self.push(atom);
            loop {
                if let Some((left, op)) = frame.binary.take() {
                    value = self.push(Ast::Binary(left, op, value));
                } else if let Some(op) = self.binary() {
                    frame.binary = Some((value, op));
                    continue 'operand;
                }
                if let Some(left) = frame.conjunction.take() {
                    value = self.push(Ast::Binary(left, Operator::And, value));
                }
                if self.take("and") {
                    frame.conjunction = Some(value);
                    continue 'operand;
                }
                if let Some(left) = frame.disjunction.take() {
                    value = self.push(Ast::Binary(left, Operator::Or, value));
                }
                if self.take("or") {
                    frame.disjunction = Some(value);
                    continue 'operand;
                }
                if outer.is_empty() {
                    if !self.rest().is_empty() || self.invalid_number {
                        return Err(self.error());
                    }
                    return Ok(Trigger { nodes: self.nodes });
                }
                if !self.take(")") {
                    return Err(self.error());
                }
                frame = outer.pop().expect("parent frame");
            }
        }
    }

    fn binary(&mut self) -> Option<Operator> {
        use Operator::*;
        [
            ("==", Eq),
            ("eq", Eq),
            (">=", Ge),
            ("<=", Le),
            (">", Gt),
            ("<", Lt),
            ("+", Add),
        ]
        .into_iter()
        .find_map(|(token, op)| self.take(token).then_some(op))
    }

    fn rhs(&mut self) -> Result<Ast, SyntaxError> {
        for (word, status) in [
            ("complete", Status::Complete),
            ("aborted", Status::Aborted),
            ("active", Status::Active),
        ] {
            if self.take(word) {
                return Ok(Ast::Status(status));
            }
        }
        if self.take("set") {
            return Ok(Ast::Integer("1".into()));
        }
        if self.take("unset") {
            return Ok(Ast::Integer("0".into()));
        }
        if self.byte().is_some_and(|b| b.is_ascii_digit())
            || (self.byte() == Some(b'.')
                && self
                    .rest()
                    .as_bytes()
                    .get(1)
                    .is_some_and(u8::is_ascii_digit))
        {
            return Ok(self.number());
        }
        self.path(false)
    }

    fn digits(&mut self) {
        while self.byte().is_some_and(|b| b.is_ascii_digit()) {
            self.pos += 1
        }
    }

    fn number(&mut self) -> Ast {
        let start = self.pos;
        self.digits();
        // Lark recognizes common.NUMBER. The transform subsequently calls
        // int(token) and reports no source position for a decimal or exponent.
        if self.byte() == Some(b'.') {
            self.invalid_number = true;
            self.pos += 1;
            self.digits();
        }
        if matches!(self.byte(), Some(b'e' | b'E')) {
            let e = self.pos;
            self.pos += 1;
            if matches!(self.byte(), Some(b'+' | b'-')) {
                self.pos += 1
            }
            if self.byte().is_some_and(|b| b.is_ascii_digit()) {
                self.invalid_number = true;
                self.digits();
            } else {
                self.pos = e
            }
        }
        // Match the default CPython integer conversion limit, including
        // leading zeros. Keep the same unlocated transform error as a decimal.
        self.invalid_number |= self.pos - start > 4300;
        let digits = self.source[start..self.pos].trim_start_matches('0');
        Ast::Integer(if digits.is_empty() {
            "0".to_owned()
        } else {
            digits.to_owned()
        })
    }

    // The grammar consumes node names one character at a time. Keywords
    // following a path may touch it. Variable names are a single CNAME token.
    fn ends_name(&self, allow_eq: bool) -> bool {
        let text = self.rest();
        for op in ["and", "or", "eq"] {
            if !keyword(text, op) || (op == "eq" && !allow_eq) {
                continue;
            }
            let rhs =
                text[op.len()..].trim_start_matches(|c: char| c.is_ascii() && is_space(c as u8));
            if rhs.starts_with(['.', '/', '(']) {
                return true;
            }
            if op == "eq" {
                let digits = rhs.bytes().take_while(u8::is_ascii_digit).count();
                let end = if digits > 0 {
                    Some(digits)
                } else {
                    ["complete", "active", "aborted", "set", "unset"]
                        .iter()
                        .find(|w| keyword(rhs, w))
                        .map(|w| w.len())
                };
                if let Some(end) = end {
                    let tail = rhs[end..].trim_start();
                    if tail.is_empty()
                        || tail.starts_with(')')
                        || keyword(tail, "or")
                        || keyword(tail, "and")
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn path(&mut self, allow_eq: bool) -> Result<Ast, SyntaxError> {
        let mut path = String::new();
        if self.take("..") {
            path.push_str("..")
        } else if self.take(".") {
            path.push('.')
        }
        if !self.take("/") {
            return Err(self.error());
        }
        loop {
            path.push('/');
            if self.take("..") {
                path.push_str("..")
            } else if self.take(".") {
                path.push('.')
            } else {
                if !self.byte().is_some_and(|b| b.is_ascii_alphanumeric()) {
                    return Err(self.error());
                }
                loop {
                    path.push(self.byte().expect("ASCII name") as char);
                    self.pos += 1;
                    self.spaces();
                    if !self
                        .byte()
                        .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
                        || self.ends_name(allow_eq)
                    {
                        break;
                    }
                }
            }
            if !self.take("/") {
                break;
            }
        }
        if !self.take(":") {
            return Ok(Ast::Node(path));
        }
        self.spaces();
        if !self
            .byte()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        {
            return Err(self.error());
        }
        let start = self.pos;
        while self
            .byte()
            .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            self.pos += 1;
        }
        Ok(Ast::Variable(path, self.source[start..self.pos].to_owned()))
    }
}
