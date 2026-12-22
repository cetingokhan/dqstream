// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The language that the conditions of a `rule` check are written in.
//!
//! An expression is read once, when the check is built, into a tree that refers to the fields by
//! index. Evaluating the tree takes a time that its size and that of the texts in the record bound, borrows text from the record and
//! allocates nothing. The language has no loops, no variables and no functions of the user, so an
//! expression is a setting and not loaded code. What it looks like is taken from the Common
//! Expression Language where the two have the same thing.
//!
//! JSON does not say which type a field has, so a value can be missing or of another type than
//! the expression needs. The part that needs it is then *undecided*, and so is what is computed
//! from it, except where the other side of `&&` or `||` settles the answer.

use std::{cmp::Ordering, mem::size_of};

use dqstream_sdk::{Error, Value};

/// Longest expression that is read, in bytes.
const MAX_LENGTH: usize = 4096;

/// How deep the tree of an expression may be, which bounds the stack that reading and evaluating
/// it take.
const MAX_DEPTH: usize = 64;

/// Words that mean something in an expression, so no field can have them as its name.
const RESERVED: [&str; 7] = ["true", "false", "null", "in", "has", "abs", "size"];

/// A condition over the fields of a record.
#[derive(Debug)]
pub(crate) struct Expression {
    /// What it computes; not a number or text as far as that is known.
    root: Node,
}

/// A part of an expression.
#[derive(Debug)]
enum Node {
    /// The value of the field at this index.
    Field(usize),
    /// Whether the field at this index is there and not `null`.
    Has(usize),
    /// `true` or `false`.
    Bool(bool),
    /// A whole number.
    Integer(i128),
    /// Any other number.
    Number(f64),
    /// A string.
    Text(Box<str>),
    /// A number with its sign turned around.
    Negative(Box<Node>),
    /// A number without its sign.
    Absolute(Box<Node>),
    /// How many characters a text has.
    Size(Box<Node>),
    /// The opposite of a condition.
    Not(Box<Node>),
    /// All of these hold.
    All(Box<[Node]>),
    /// At least one of these holds.
    Any(Box<[Node]>),
    /// Two numbers and what to compute from them.
    Compute(Operation, Box<(Node, Node)>),
    /// Two values and how they have to compare.
    Compare(Comparison, Box<(Node, Node)>),
    /// The value equals one of the others.
    In(Box<Node>, Box<[Node]>),
}

/// What is computed from two numbers.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Operation {
    /// `+`
    Add,
    /// `-`
    Subtract,
    /// `*`
    Multiply,
    /// `/`, always with a fraction.
    Divide,
}

/// How two values have to compare.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Comparison {
    /// `==`
    Equal,
    /// `!=`
    NotEqual,
    /// `<`
    Less,
    /// `<=`
    AtMost,
    /// `>`
    Greater,
    /// `>=`
    AtLeast,
}

/// What is known about the type of a part before any record is read.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// It depends on the record.
    Unknown,
    /// A condition.
    Bool,
    /// A number of either kind.
    Number,
    /// A string.
    Text,
}

impl Kind {
    /// What messages call it.
    fn name(self) -> &'static str {
        match self {
            Self::Unknown => "a field",
            Self::Bool => "a condition",
            Self::Number => "a number",
            Self::Text => "a text",
        }
    }
}

impl Expression {
    /// Reads an expression.
    ///
    /// # Arguments
    ///
    /// * `text` - the expression, such as `amount > 0 && currency == "EUR"`.
    /// * `fields` - the names it can use, in the order of the values it is evaluated with.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] saying where the expression cannot be read, uses a name that is
    /// not a field, or uses a value as what it cannot be.
    pub(crate) fn new(text: &str, fields: &[&str]) -> Result<Self, Error> {
        if let Some(name) = fields.iter().find(|name| RESERVED.contains(name)) {
            return Err(Error::Config(format!(
                "a field cannot be named '{name}', which has a meaning in expressions"
            )));
        }
        if text.len() > MAX_LENGTH {
            return Err(Error::Config(format!(
                "an expression can have at most {MAX_LENGTH} bytes, not {}",
                text.len()
            )));
        }
        let mut reader = Reader {
            text,
            at: 0,
            start: 0,
            token: Token::End,
            fields,
            used: false,
        };
        let root = reader.next().and_then(|()| {
            let part = reader.any(0)?;
            if reader.token != Token::End {
                return Err(reader.wrong("expected an operator or the end"));
            }
            part.needs(Kind::Bool)?;
            if !reader.used {
                return Err(Problem::new(0, "it uses no field"));
            }
            Ok(part.node)
        });
        match root {
            Ok(root) => Ok(Self { root }),
            Err(Problem { at, what }) => {
                let column = text.get(..at).unwrap_or(text).chars().count() + 1;
                Err(Error::Config(format!(
                    "'{text}', character {column}: {what}"
                )))
            }
        }
    }

    /// Whether the record meets the condition; `None` if that is undecided.
    ///
    /// # Arguments
    ///
    /// * `values` - the fields of the record, in the order of the names given to [`Self::new`].
    pub(crate) fn holds(&self, values: &[Value<'_>]) -> Option<bool> {
        self.root.condition(values)
    }

    /// The most memory it holds beside itself, in bytes.
    pub(crate) fn heap_bytes(&self) -> usize {
        self.root.heap_bytes()
    }
}

impl Node {
    /// What the part comes to as a condition.
    ///
    /// # Arguments
    ///
    /// * `values` - the fields of the record.
    fn condition(&self, values: &[Value<'_>]) -> Option<bool> {
        match self.value(values) {
            Value::Bool(value) => Some(value),
            _ => None,
        }
    }

    /// What the part comes to; [`Value::Missing`], `Null` and `Composite` are all undecided.
    ///
    /// # Arguments
    ///
    /// * `values` - the fields of the record.
    fn value<'a>(&'a self, values: &[Value<'a>]) -> Value<'a> {
        let decided = |answer: Option<bool>| answer.map_or(Value::Missing, Value::Bool);
        match self {
            Self::Field(index) => values.get(*index).copied().unwrap_or(Value::Missing),
            Self::Has(index) => Value::Bool(!matches!(
                values.get(*index),
                None | Some(Value::Missing | Value::Null)
            )),
            Self::Bool(value) => Value::Bool(*value),
            Self::Integer(value) => Value::Integer(*value),
            Self::Number(value) => Value::Number(*value),
            Self::Text(value) => Value::Text(value),
            Self::Negative(part) => match part.value(values) {
                Value::Integer(value) => value.checked_neg().map_or(Value::Missing, Value::Integer),
                Value::Number(value) => Value::Number(-value),
                _ => Value::Missing,
            },
            Self::Absolute(part) => match part.value(values) {
                Value::Integer(value) => value.checked_abs().map_or(Value::Missing, Value::Integer),
                Value::Number(value) => Value::Number(value.abs()),
                _ => Value::Missing,
            },
            Self::Size(part) => match part.value(values) {
                Value::Text(text) => {
                    i128::try_from(text.chars().count()).map_or(Value::Missing, Value::Integer)
                }
                _ => Value::Missing,
            },
            Self::Not(part) => decided(part.condition(values).map(|holds| !holds)),
            Self::All(parts) => decided(settled(parts, values, false)),
            Self::Any(parts) => decided(settled(parts, values, true)),
            Self::Compute(operation, sides) => {
                operation.apply(sides.0.value(values), sides.1.value(values))
            }
            Self::Compare(comparison, sides) => {
                decided(comparison.holds(sides.0.value(values), sides.1.value(values)))
            }
            Self::In(part, options) => {
                let value = part.value(values);
                // Undecided if the value can be compared with none of them.
                let mut found = None;
                for option in options {
                    match Comparison::Equal.holds(value, option.value(values)) {
                        Some(true) => return Value::Bool(true),
                        Some(false) => found = Some(false),
                        None => {}
                    }
                }
                decided(found)
            }
        }
    }

    /// Bytes on the heap below this part.
    fn heap_bytes(&self) -> usize {
        let list = |parts: &[Node]| {
            parts
                .iter()
                .map(|part| size_of::<Node>() + part.heap_bytes())
                .sum::<usize>()
        };
        match self {
            Self::Field(_) | Self::Has(_) | Self::Bool(_) | Self::Integer(_) | Self::Number(_) => 0,
            Self::Text(text) => text.len(),
            Self::Negative(part) | Self::Absolute(part) | Self::Size(part) | Self::Not(part) => {
                size_of::<Node>() + part.heap_bytes()
            }
            Self::All(parts) | Self::Any(parts) => list(parts),
            Self::Compute(_, sides) | Self::Compare(_, sides) => {
                size_of::<(Node, Node)>() + sides.0.heap_bytes() + sides.1.heap_bytes()
            }
            Self::In(part, options) => size_of::<Node>() + part.heap_bytes() + list(options),
        }
    }
}

/// Joins conditions: `answer` as soon as one of them is that, undecided if none is and one is
/// undecided, and the opposite otherwise.
///
/// # Arguments
///
/// * `parts` - the conditions.
/// * `values` - the fields of the record.
/// * `answer` - `false` for `&&`, `true` for `||`.
fn settled(parts: &[Node], values: &[Value<'_>], answer: bool) -> Option<bool> {
    let mut joined = Some(!answer);
    for part in parts {
        match part.condition(values) {
            Some(holds) if holds == answer => return Some(answer),
            Some(_) => {}
            None => joined = None,
        }
    }
    joined
}

impl Operation {
    /// The result, exact for whole numbers unless they are divided or grow too large. Undecided
    /// if a side is not a number or the result is not a finite one.
    ///
    /// # Arguments
    ///
    /// * `left` - the first number.
    /// * `right` - the second number.
    fn apply<'a>(self, left: Value<'a>, right: Value<'a>) -> Value<'a> {
        if let (Value::Integer(left), Value::Integer(right)) = (left, right) {
            let exact = match self {
                Self::Add => left.checked_add(right),
                Self::Subtract => left.checked_sub(right),
                Self::Multiply => left.checked_mul(right),
                Self::Divide => None,
            };
            if let Some(exact) = exact {
                return Value::Integer(exact);
            }
        }
        let (Some(left), Some(right)) = (left.as_f64(), right.as_f64()) else {
            return Value::Missing;
        };
        let result = match self {
            Self::Add => left + right,
            Self::Subtract => left - right,
            Self::Multiply => left * right,
            Self::Divide => left / right,
        };
        if result.is_finite() {
            Value::Number(result)
        } else {
            Value::Missing
        }
    }
}

impl Comparison {
    /// Whether two values compare as asked; `None` if they cannot be compared.
    ///
    /// # Arguments
    ///
    /// * `left` - the first value.
    /// * `right` - the second value.
    fn holds(self, left: Value<'_>, right: Value<'_>) -> Option<bool> {
        let order = match (left, right) {
            (Value::Text(left), Value::Text(right)) => left.cmp(right),
            (Value::Integer(left), Value::Integer(right)) => left.cmp(&right),
            // Conditions have no order.
            (Value::Bool(left), Value::Bool(right)) => match self {
                Self::Equal | Self::NotEqual => left.cmp(&right),
                _ => return None,
            },
            _ => left.as_f64()?.partial_cmp(&right.as_f64()?)?,
        };
        Some(match self {
            Self::Equal => order == Ordering::Equal,
            Self::NotEqual => order != Ordering::Equal,
            Self::Less => order == Ordering::Less,
            Self::AtMost => order != Ordering::Greater,
            Self::Greater => order == Ordering::Greater,
            Self::AtLeast => order != Ordering::Less,
        })
    }
}

/// The smallest pieces of an expression.
#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// A name or a word such as `in`.
    Word(String),
    /// A whole number.
    Integer(i128),
    /// Any other number.
    Number(f64),
    /// A string, without its quotes.
    Text(String),
    /// An operator, a bracket or a comma.
    Sign(&'static str),
    /// Nothing is left.
    End,
}

/// Every operator, bracket and comma, those that begin like another one first.
const SIGNS: [&str; 19] = [
    "==", "!=", "<=", ">=", "&&", "||", "<", ">", "!", "+", "-", "*", "/", "(", ")", "[", "]", ",",
    ".",
];

/// Why an expression is refused.
struct Problem {
    /// Where, in bytes from its start.
    at: usize,
    /// What is wrong there.
    what: String,
}

impl Problem {
    /// Notes a problem.
    ///
    /// # Arguments
    ///
    /// * `at` - where, in bytes from the start of the expression.
    /// * `what` - what is wrong there.
    fn new(at: usize, what: impl Into<String>) -> Self {
        Self {
            at,
            what: what.into(),
        }
    }
}

/// A part that was read, and what is known about it.
struct Part {
    /// The part itself.
    node: Node,
    /// What it comes to.
    kind: Kind,
    /// How many levels its tree has.
    depth: usize,
    /// Where it starts, in bytes from the start of the expression.
    at: usize,
}

impl Part {
    /// Refuses a part that is known to be something else.
    ///
    /// # Arguments
    ///
    /// * `kind` - what it has to be.
    fn needs(&self, kind: Kind) -> Result<(), Problem> {
        if self.kind == kind || self.kind == Kind::Unknown {
            return Ok(());
        }
        Err(Problem::new(
            self.at,
            format!("expected {}, not {}", kind.name(), self.kind.name()),
        ))
    }

    /// A part made of others.
    ///
    /// # Arguments
    ///
    /// * `node` - the part.
    /// * `kind` - what it comes to.
    /// * `below` - the most levels of the parts it is made of.
    /// * `at` - where it starts.
    fn over(node: Node, kind: Kind, below: usize, at: usize) -> Result<Self, Problem> {
        if below >= MAX_DEPTH {
            return Err(too_deep(at));
        }
        Ok(Self {
            node,
            kind,
            depth: below + 1,
            at,
        })
    }
}

/// The problem of an expression with too many levels.
///
/// # Arguments
///
/// * `at` - where it was noticed.
fn too_deep(at: usize) -> Problem {
    Problem::new(
        at,
        format!("it is nested, or chains operators, more than {MAX_DEPTH} levels deep"),
    )
}

/// Reads an expression from left to right, one token ahead.
///
/// The methods that read a part take `depth`, how many of them are already waiting for it, so
/// that brackets cannot use up the stack.
struct Reader<'t> {
    /// The expression.
    text: &'t str,
    /// Where the next token is looked for.
    at: usize,
    /// Where the current token starts.
    start: usize,
    /// The current token.
    token: Token,
    /// The names of the fields.
    fields: &'t [&'t str],
    /// A field was used.
    used: bool,
}

impl Reader<'_> {
    /// The problem that the current token is not what it should be.
    ///
    /// # Arguments
    ///
    /// * `expected` - what should be there.
    fn wrong(&self, expected: &str) -> Problem {
        Problem::new(self.start, expected)
    }

    /// Reads the next token.
    fn next(&mut self) -> Result<(), Problem> {
        let rest = &self.text[self.at..];
        let trimmed = rest.trim_start();
        self.start = self.at + (rest.len() - trimmed.len());
        let (token, length) = match trimmed.chars().next() {
            None => (Token::End, 0),
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                let end = trimmed
                    .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .unwrap_or(trimmed.len());
                (Token::Word(trimmed[..end].to_string()), end)
            }
            Some(c) if c.is_ascii_digit() => number(trimmed, self.start)?,
            Some(quote @ ('"' | '\'')) => quoted(trimmed, quote, self.start)?,
            Some(c) => match SIGNS.iter().find(|sign| trimmed.starts_with(**sign)) {
                Some(sign) => (Token::Sign(sign), sign.len()),
                None => return Err(Problem::new(self.start, format!("unexpected {c:?}"))),
            },
        };
        self.token = token;
        self.at = self.start + length;
        Ok(())
    }

    /// Whether the current token is this sign; if so, goes on to the next one.
    ///
    /// # Arguments
    ///
    /// * `sign` - the operator, bracket or comma.
    fn takes(&mut self, sign: &'static str) -> Result<bool, Problem> {
        let found = self.token == Token::Sign(sign);
        if found {
            self.next()?;
        }
        Ok(found)
    }

    /// Goes past a sign that has to be there.
    ///
    /// # Arguments
    ///
    /// * `sign` - the operator, bracket or comma.
    fn expect(&mut self, sign: &'static str) -> Result<(), Problem> {
        if self.takes(sign)? {
            Ok(())
        } else {
            Err(self.wrong(&format!("expected '{sign}'")))
        }
    }

    /// Reads conditions joined by `||`, or a single part.
    ///
    /// # Arguments
    ///
    /// * `depth` - how many parts are waiting for this one.
    fn any(&mut self, depth: usize) -> Result<Part, Problem> {
        // Each level of brackets passes here.
        if depth > MAX_DEPTH {
            return Err(too_deep(self.start));
        }
        self.joined("||", Node::Any, |reader| reader.all(depth))
    }

    /// Reads conditions joined by `&&`, or a single part.
    ///
    /// # Arguments
    ///
    /// * `depth` - how many parts are waiting for this one.
    fn all(&mut self, depth: usize) -> Result<Part, Problem> {
        self.joined("&&", Node::All, |reader| reader.comparison(depth))
    }

    /// Reads parts with the same sign between them.
    ///
    /// # Arguments
    ///
    /// * `sign` - the sign.
    /// * `join` - makes one part of them.
    /// * `read` - reads one of them.
    fn joined(
        &mut self,
        sign: &'static str,
        join: fn(Box<[Node]>) -> Node,
        read: impl Fn(&mut Self) -> Result<Part, Problem>,
    ) -> Result<Part, Problem> {
        let first = read(self)?;
        if self.token != Token::Sign(sign) {
            return Ok(first);
        }
        first.needs(Kind::Bool)?;
        let (at, mut below, mut nodes) = (first.at, first.depth, vec![first.node]);
        while self.takes(sign)? {
            let part = read(self)?;
            part.needs(Kind::Bool)?;
            below = below.max(part.depth);
            nodes.push(part.node);
        }
        Part::over(join(nodes.into()), Kind::Bool, below, at)
    }

    /// Reads a comparison, or a single part. Comparisons do not chain.
    ///
    /// # Arguments
    ///
    /// * `depth` - how many parts are waiting for this one.
    fn comparison(&mut self, depth: usize) -> Result<Part, Problem> {
        let left = self.sum(depth)?;
        if self.token == Token::Word("in".into()) {
            self.next()?;
            return self.options(left);
        }
        let comparison = match self.token {
            Token::Sign("==") => Comparison::Equal,
            Token::Sign("!=") => Comparison::NotEqual,
            Token::Sign("<") => Comparison::Less,
            Token::Sign("<=") => Comparison::AtMost,
            Token::Sign(">") => Comparison::Greater,
            Token::Sign(">=") => Comparison::AtLeast,
            _ => return Ok(left),
        };
        let sign = self.start;
        self.next()?;
        let right = self.sum(depth)?;
        let ordered = !matches!(comparison, Comparison::Equal | Comparison::NotEqual);
        if ordered && (left.kind == Kind::Bool || right.kind == Kind::Bool) {
            return Err(Problem::new(sign, "conditions have no order"));
        }
        if left.kind != Kind::Unknown {
            right.needs(left.kind)?;
        }
        let below = left.depth.max(right.depth);
        let node = Node::Compare(comparison, Box::new((left.node, right.node)));
        Part::over(node, Kind::Bool, below, left.at)
    }

    /// Reads the list after `in`: one or more numbers, texts or conditions written out.
    ///
    /// # Arguments
    ///
    /// * `left` - the part before `in`.
    fn options(&mut self, left: Part) -> Result<Part, Problem> {
        self.expect("[")?;
        let mut nodes = Vec::new();
        loop {
            let negative = self.takes("-")?;
            let at = self.start;
            let token = std::mem::replace(&mut self.token, Token::End);
            let (node, kind) = match token {
                Token::Integer(value) => {
                    let value = if negative { -value } else { value };
                    (Node::Integer(value), Kind::Number)
                }
                Token::Number(value) => {
                    let value = if negative { -value } else { value };
                    (Node::Number(value), Kind::Number)
                }
                Token::Text(value) if !negative => (Node::Text(value.into()), Kind::Text),
                Token::Word(word) if !negative && (word == "true" || word == "false") => {
                    (Node::Bool(word == "true"), Kind::Bool)
                }
                _ => return Err(Problem::new(at, "expected a number, a text, true or false")),
            };
            if left.kind != Kind::Unknown && left.kind != kind {
                let what = format!("expected {}, not {}", left.kind.name(), kind.name());
                return Err(Problem::new(at, what));
            }
            nodes.push(node);
            self.next()?;
            if !self.takes(",")? {
                break;
            }
        }
        self.expect("]")?;
        let node = Node::In(Box::new(left.node), nodes.into());
        Part::over(node, Kind::Bool, left.depth, left.at)
    }

    /// Reads numbers with `+` and `-` between them, or a single part.
    ///
    /// # Arguments
    ///
    /// * `depth` - how many parts are waiting for this one.
    fn sum(&mut self, depth: usize) -> Result<Part, Problem> {
        let signs = [("+", Operation::Add), ("-", Operation::Subtract)];
        self.computed(signs, |reader| reader.product(depth))
    }

    /// Reads numbers with `*` and `/` between them, or a single part.
    ///
    /// # Arguments
    ///
    /// * `depth` - how many parts are waiting for this one.
    fn product(&mut self, depth: usize) -> Result<Part, Problem> {
        let signs = [("*", Operation::Multiply), ("/", Operation::Divide)];
        self.computed(signs, |reader| reader.signed(depth))
    }

    /// Reads numbers with either of two signs between them, computed from left to right.
    ///
    /// # Arguments
    ///
    /// * `signs` - the signs and what they stand for.
    /// * `read` - reads one of the numbers.
    fn computed(
        &mut self,
        signs: [(&'static str, Operation); 2],
        read: impl Fn(&mut Self) -> Result<Part, Problem>,
    ) -> Result<Part, Problem> {
        let mut left = read(self)?;
        while let Some((_, operation)) = signs
            .iter()
            .find(|(sign, _)| self.token == Token::Sign(sign))
        {
            left.needs(Kind::Number)?;
            self.next()?;
            let right = read(self)?;
            right.needs(Kind::Number)?;
            let below = left.depth.max(right.depth);
            let node = Node::Compute(*operation, Box::new((left.node, right.node)));
            left = Part::over(node, Kind::Number, below, left.at)?;
        }
        Ok(left)
    }

    /// Reads a part with `!` or `-` in front of it, or without.
    ///
    /// # Arguments
    ///
    /// * `depth` - how many parts are waiting for this one.
    fn signed(&mut self, depth: usize) -> Result<Part, Problem> {
        let at = self.start;
        if depth > MAX_DEPTH {
            return Err(too_deep(at));
        }
        let (kind, wrap): (Kind, fn(Box<Node>) -> Node) = if self.takes("!")? {
            (Kind::Bool, Node::Not)
        } else if self.takes("-")? {
            (Kind::Number, Node::Negative)
        } else {
            return self.single(depth);
        };
        let part = self.signed(depth + 1)?;
        part.needs(kind)?;
        Part::over(wrap(Box::new(part.node)), kind, part.depth, at)
    }

    /// Reads a field, a value written out, a function or a part in brackets.
    ///
    /// # Arguments
    ///
    /// * `depth` - how many parts are waiting for this one.
    fn single(&mut self, depth: usize) -> Result<Part, Problem> {
        let at = self.start;
        let leaf = |node, kind| Part {
            node,
            kind,
            depth: 1,
            at,
        };
        let token = self.token.clone();
        self.next()?;
        match token {
            Token::Integer(value) => Ok(leaf(Node::Integer(value), Kind::Number)),
            Token::Number(value) => Ok(leaf(Node::Number(value), Kind::Number)),
            Token::Text(value) => Ok(leaf(Node::Text(value.into()), Kind::Text)),
            Token::Sign("(") => {
                let mut part = self.any(depth + 1)?;
                self.expect(")")?;
                part.at = at;
                Ok(part)
            }
            Token::Word(word) => match word.as_str() {
                "true" | "false" => Ok(leaf(Node::Bool(word == "true"), Kind::Bool)),
                "has" => {
                    self.expect("(")?;
                    let name = self.start;
                    let Token::Word(field) = self.token.clone() else {
                        return Err(self.wrong("expected the name of a field"));
                    };
                    self.next()?;
                    let index = self.field(&field, name)?;
                    self.expect(")")?;
                    Ok(leaf(Node::Has(index), Kind::Bool))
                }
                "abs" => self.function(Kind::Number, Node::Absolute, depth, at),
                "size" => self.function(Kind::Text, Node::Size, depth, at),
                "null" => Err(Problem::new(at, "write has(field) to ask for null")),
                name => {
                    let index = self.field(name, at)?;
                    Ok(leaf(Node::Field(index), Kind::Unknown))
                }
            },
            _ => Err(Problem::new(at, "expected a field, a value or '('")),
        }
    }

    /// Reads what a function that gives a number is asked about, with its brackets.
    ///
    /// # Arguments
    ///
    /// * `takes` - what it is asked about.
    /// * `wrap` - makes the function of it.
    /// * `depth` - how many parts are waiting for this one.
    /// * `at` - where the function starts.
    fn function(
        &mut self,
        takes: Kind,
        wrap: fn(Box<Node>) -> Node,
        depth: usize,
        at: usize,
    ) -> Result<Part, Problem> {
        self.expect("(")?;
        let part = self.any(depth + 1)?;
        part.needs(takes)?;
        self.expect(")")?;
        Part::over(wrap(Box::new(part.node)), Kind::Number, part.depth, at)
    }

    /// The index of a field, or the problem that there is none of that name.
    ///
    /// # Arguments
    ///
    /// * `name` - the name as written.
    /// * `at` - where it was written.
    fn field(&mut self, name: &str, at: usize) -> Result<usize, Problem> {
        self.used = true;
        let index = self.fields.iter().position(|field| *field == name);
        index.ok_or_else(|| {
            let fields = self.fields.join(", ");
            Problem::new(
                at,
                format!("'{name}' is not a field of the record. Its fields: [{fields}]"),
            )
        })
    }
}

/// Reads a number at the start of a text, and says how many bytes it has.
///
/// # Arguments
///
/// * `text` - starts with a digit.
/// * `at` - where it is in the expression.
fn number(text: &str, at: usize) -> Result<(Token, usize), Problem> {
    let digits = |from: usize| {
        text[from..]
            .find(|c: char| !c.is_ascii_digit())
            .map_or(text.len(), |length| from + length)
    };
    let whole = digits(0);
    let mut end = whole;
    if text[end..].starts_with('.') {
        let after = digits(end + 1);
        if after == end + 1 {
            return Err(Problem::new(at, "expected digits after the point"));
        }
        end = after;
    }
    if text[end..].starts_with(['e', 'E']) {
        let sign = usize::from(text[end + 1..].starts_with(['+', '-']));
        let after = digits(end + 1 + sign);
        if after == end + 1 + sign {
            return Err(Problem::new(at, "expected digits in the exponent"));
        }
        end = after;
    }
    if text[end..].starts_with(|c: char| c.is_alphanumeric() || c == '_') {
        return Err(Problem::new(at, "a name cannot start with a digit"));
    }
    let written = &text[..end];
    let token = if end == whole {
        written.parse().ok().map(Token::Integer)
    } else {
        let value: Option<f64> = written.parse().ok();
        value.filter(|value| value.is_finite()).map(Token::Number)
    };
    let token = token.ok_or_else(|| Problem::new(at, "the number is too large"))?;
    Ok((token, end))
}

/// Reads a string at the start of a text, and says how many bytes it has with its quotes.
///
/// # Arguments
///
/// * `text` - starts with the quote.
/// * `quote` - what the string ends with.
/// * `at` - where it is in the expression.
fn quoted(text: &str, quote: char, at: usize) -> Result<(Token, usize), Problem> {
    let mut value = String::new();
    let mut chars = text.char_indices().skip(1);
    while let Some((index, c)) = chars.next() {
        match c {
            _ if c == quote => return Ok((Token::Text(value), index + 1)),
            '\\' => match chars.next() {
                Some((_, 'n')) => value.push('\n'),
                Some((_, 't')) => value.push('\t'),
                Some((_, c @ ('\\' | '"' | '\''))) => value.push(c),
                _ => {
                    let what = r#"after a backslash, expected one of \ " ' n t"#;
                    return Err(Problem::new(at + index, what));
                }
            },
            _ => value.push(c),
        }
    }
    Err(Problem::new(at, "the text has no closing quote"))
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{Error, Value};

    use super::{Expression, MAX_DEPTH, MAX_LENGTH};

    const FIELDS: [&str; 4] = ["amount", "limit", "currency", "paid"];

    /// What an expression says about a record with these four fields.
    fn with(text: &str, values: [Value<'_>; 4]) -> Option<bool> {
        Expression::new(text, &FIELDS)
            .unwrap_or_else(|e| panic!("{e}"))
            .holds(&values)
    }

    /// The same for an ordinary record.
    fn holds(text: &str) -> Option<bool> {
        let currency = Value::Text("EUR");
        with(
            text,
            [
                Value::Integer(7),
                Value::Number(2.5),
                currency,
                Value::Bool(true),
            ],
        )
    }

    fn refusal(text: &str) -> String {
        match Expression::new(text, &FIELDS) {
            Err(Error::Config(message)) => message,
            other => panic!("{text}: {other:?}"),
        }
    }

    #[test]
    fn computes_and_compares() {
        for (text, expected) in [
            ("amount == 7", true),
            ("amount == 7.0", true),
            ("amount != 7", false),
            ("limit < amount", true),
            ("amount <= 7 && amount >= 7", true),
            ("amount > 7 || limit > 7", false),
            ("amount - limit == 4.5", true),
            ("amount + 1 * 2 == 9", true),
            ("(amount + 1) * 2 == 16", true),
            ("amount - 2 - 1 == 4", true),
            ("amount / 2 == 3.5", true),
            ("-amount == -7", true),
            ("- -amount == 7", true),
            ("abs(limit - amount) == 4.5", true),
            ("amount > -1e3", true),
            ("currency == \"EUR\"", true),
            ("currency == 'EUR'", true),
            ("currency < 'FRA'", true),
            ("size(currency) == 3", true),
            ("currency in ['USD', 'EUR']", true),
            ("amount in [1, -7, 7.0]", true),
            ("amount in [1]", false),
            ("paid", true),
            ("!paid", false),
            ("paid == true", true),
            ("!(amount > 7) && paid", true),
            ("paid || amount > 7 && amount < 0", true),
            ("has(amount)", true),
            ("true && paid", true),
        ] {
            assert_eq!(holds(text), Some(expected), "{text}");
        }
    }

    #[test]
    fn whole_numbers_are_exact_until_they_grow_too_large() {
        let large = 9_007_199_254_740_993_i128;
        let values = |a, b| {
            [
                Value::Integer(a),
                Value::Integer(b),
                Value::Null,
                Value::Null,
            ]
        };
        assert_eq!(
            with("amount == limit", values(large, large - 1)),
            Some(false)
        );
        assert_eq!(
            with("amount - limit == 1", values(large, large - 1)),
            Some(true)
        );
        assert_eq!(
            with("amount * limit > 0", values(i128::MAX, 2)),
            Some(true),
            "goes on as a double"
        );
        assert_eq!(with("-amount > 0", values(i128::MIN, 0)), None);
        assert_eq!(with("abs(amount) > 0", values(i128::MIN, 0)), None);
    }

    #[test]
    fn a_value_that_cannot_be_used_leaves_the_condition_undecided() {
        for amount in [
            Value::Missing,
            Value::Null,
            Value::Composite,
            Value::Text("7"),
            Value::Bool(true),
        ] {
            let values = [amount, Value::Integer(0), Value::Text("EUR"), Value::Null];
            for text in [
                "amount > 0",
                "amount != 0",
                "!(amount > 0)",
                "amount + 1 > 0",
                "-amount < 0",
                "abs(amount) > 0",
                "amount in [1, 2]",
                "amount > 0 && currency == 'EUR'",
                "amount > 0 || currency == 'USD'",
            ] {
                assert_eq!(with(text, values), None, "{text} with {amount:?}");
            }
            // The other side settles these.
            assert_eq!(with("amount > 0 && currency == 'USD'", values), Some(false));
            assert_eq!(with("amount > 0 || currency == 'EUR'", values), Some(true));
        }
        assert_eq!(holds("amount / 0 > 1"), None);
        assert_eq!(holds("amount"), None, "not a condition");
        assert_eq!(holds("size(amount) > 1"), None);
        assert_eq!(holds("paid > limit"), None);
    }

    #[test]
    fn has_asks_for_a_value_that_is_not_null() {
        for (value, expected) in [
            (Value::Missing, false),
            (Value::Null, false),
            (Value::Composite, true),
            (Value::Text(""), true),
        ] {
            let values = [value, Value::Missing, Value::Missing, Value::Missing];
            assert_eq!(with("has(amount)", values), Some(expected), "{value:?}");
        }
    }

    #[test]
    fn reads_text_with_escapes_and_any_letters() {
        let values = |text| {
            [
                Value::Missing,
                Value::Missing,
                Value::Text(text),
                Value::Missing,
            ]
        };
        assert_eq!(
            with(r#"currency == "a\"b\\""#, values(r#"a"b\"#)),
            Some(true)
        );
        assert_eq!(with(r"currency == 'a\n\t\''", values("a\n\t'")), Some(true));
        assert_eq!(with("currency == 'çğ'", values("çğ")), Some(true));
        assert_eq!(with("size(currency) == 2", values("çğ")), Some(true));
    }

    #[test]
    fn refuses_what_cannot_be_read_and_says_where() {
        for (text, expected) in [
            ("", "character 1: expected a field"),
            ("amount >", "character 9: expected a field"),
            ("amount > 0 0", "character 12: expected an operator"),
            ("amount = 0", "character 8: unexpected '='"),
            ("(amount > 0", "character 12: expected ')'"),
            (
                "total > 0",
                "'total' is not a field of the record. Its fields: [amount,",
            ),
            ("has(total)", "character 5: 'total' is not a field"),
            ("has(1)", "expected the name of a field"),
            ("amount == null", "write has(field)"),
            ("currency == 'EUR", "no closing quote"),
            (r"currency == 'E\R'", "after a backslash"),
            ("'çğ' == currency &", "character 18: unexpected '&'"),
            ("amount > 1.", "digits after the point"),
            ("amount > 1e", "digits in the exponent"),
            ("amount > 1e999", "too large"),
            ("amount > 7days", "cannot start with a digit"),
            ("amount in []", "expected a number, a text"),
            ("amount in [limit]", "expected a number, a text"),
            ("0 < amount < 5", "expected an operator or the end"),
            ("avg.amount > 0", "'avg' is not a field"),
        ] {
            let message = refusal(text);
            assert!(message.contains(expected), "{text}: {message}");
        }
    }

    #[test]
    fn refuses_values_that_can_never_be_used_like_that() {
        for (text, expected) in [
            ("amount + 1", "expected a condition, not a number"),
            ("size(currency)", "expected a condition, not a number"),
            ("amount + 'a' > 1", "expected a number, not a text"),
            ("amount > 0 && 1", "expected a condition, not a number"),
            ("!1", "expected a condition, not a number"),
            ("-'a' == amount", "expected a number, not a text"),
            (
                "abs(paid && paid) > 1",
                "expected a number, not a condition",
            ),
            ("amount + 1 == 'a'", "expected a number, not a text"),
            ("(amount > 1) > paid", "conditions have no order"),
            ("size(currency) in ['a']", "expected a number, not a text"),
            ("1 == 1", "uses no field"),
        ] {
            let message = refusal(text);
            assert!(message.contains(expected), "{text}: {message}");
        }
        assert!(Expression::new("has(in)", &["in"]).is_err());
    }

    #[test]
    fn bounds_the_size_and_depth() {
        assert!(refusal(&" ".repeat(MAX_LENGTH + 1)).contains("at most"));
        for text in [
            format!("{}paid{}", "(".repeat(2000), ")".repeat(2000)),
            format!("{}paid", "!".repeat(4000)),
            format!("{}amount > 0", "-".repeat(4000)),
            format!("amount{} > 0", "+1".repeat(MAX_DEPTH)),
            format!("{}amount{} > 0", "abs(".repeat(700), ")".repeat(700)),
        ] {
            assert!(refusal(&text).contains("levels deep"), "{}", &text[..40]);
        }
        // Conditions in a row are one level.
        assert_eq!(
            holds(&format!("paid{}", " && paid".repeat(400))),
            Some(true)
        );
        assert_eq!(
            holds(&format!("{}paid{}", "(".repeat(60), ")".repeat(60))),
            Some(true)
        );
    }
}
