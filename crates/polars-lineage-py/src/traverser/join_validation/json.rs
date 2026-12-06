//! Read only join options from Polars' serialized DSL.

use polars_lineage_core::ir::JoinValidation;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::mem;

use super::JoinOptions;

#[pyclass]
#[derive(Default)]
pub(super) struct JoinWriter {
    parser: Parser,
    failed: bool,
}

#[pymethods]
impl JoinWriter {
    fn write(&mut self, data: &[u8]) -> PyResult<usize> {
        self.failed |= self.parser.write(data).is_none();
        if self.failed {
            return Err(PyValueError::new_err(
                "invalid or unsupported Polars plan JSON",
            ));
        }
        Ok(data.len())
    }
}

impl JoinWriter {
    pub(super) fn take_joins(&mut self) -> Option<Vec<(JoinOptions, JoinValidation)>> {
        if self.failed {
            return None;
        }
        self.parser.finish()
    }
}

#[derive(Clone, Copy)]
enum Slot {
    Skip,
    Plan,
    Plans,
    Node(Option<usize>),
    Options(usize),
    Args(usize),
    How(usize),
    Suffix(usize),
    Validation(usize),
}

impl Slot {
    fn needs_string(self) -> bool {
        matches!(self, Self::How(_) | Self::Suffix(_) | Self::Validation(_))
    }
}

enum State {
    Value(Slot),
    Key(Slot, bool),
    Colon(Slot),
    ObjectNext(Slot),
    ArrayItem(Slot, bool),
    ArrayNext(Slot),
}

enum Token {
    Punctuation(u8),
    String(Option<String>),
    Atom,
}

#[derive(Default)]
enum Lex {
    #[default]
    Start,
    Atom,
    String {
        capture: bool,
        escape: bool,
        hex: u8,
    },
}

#[derive(Default)]
struct Join {
    how: Option<String>,
    suffix: Option<String>,
    validation: Option<JoinValidation>,
}

struct Parser {
    // Each entry is the next grammar state after finishing a nested value.
    stack: Vec<State>,
    joins: Vec<Join>,
    lex: Lex,
    token: Vec<u8>,
}

impl Default for Parser {
    fn default() -> Self {
        Self {
            stack: vec![State::Value(Slot::Plan)],
            joins: Vec::new(),
            lex: Lex::Start,
            token: Vec::new(),
        }
    }
}

impl Parser {
    fn write(&mut self, chunk: &[u8]) -> Option<()> {
        for &byte in chunk {
            match &mut self.lex {
                Lex::String {
                    capture,
                    escape,
                    hex,
                } => {
                    if *capture {
                        self.token.push(byte);
                    }
                    if *hex > 0 {
                        if !byte.is_ascii_hexdigit() {
                            return None;
                        }
                        *hex -= 1;
                    } else if *escape {
                        *escape = false;
                        match byte {
                            b'u' => *hex = 4,
                            b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                            _ => return None,
                        }
                    } else {
                        match byte {
                            b'"' => {
                                let value = if *capture {
                                    Some(serde_json::from_slice::<String>(&self.token).ok()?)
                                } else {
                                    None
                                };
                                self.lex = Lex::Start;
                                self.token.clear();
                                self.accept(Token::String(value))?;
                            }
                            b'\\' => *escape = true,
                            0..=0x1f => return None,
                            _ => {}
                        }
                    }
                    continue;
                }
                Lex::Atom if !matches!(byte, b' ' | b'\n' | b'\r' | b'\t' | b',' | b']' | b'}') => {
                    // Polars emits only booleans, null, and machine-sized numbers.
                    if self.token.len() == 64 {
                        return None;
                    }
                    self.token.push(byte);
                    continue;
                }
                Lex::Atom => self.finish_atom()?,
                Lex::Start => {}
            }
            match byte {
                b' ' | b'\n' | b'\r' | b'\t' => {}
                b'{' | b'}' | b'[' | b']' | b':' | b',' => self.accept(Token::Punctuation(byte))?,
                b'"' => {
                    let capture = match self.stack.last()? {
                        State::Key(slot, _) => !matches!(slot, Slot::Skip),
                        State::Value(slot) | State::ArrayItem(slot, _) => slot.needs_string(),
                        _ => false,
                    };
                    if capture {
                        self.token.push(byte);
                    }
                    self.lex = Lex::String {
                        capture,
                        escape: false,
                        hex: 0,
                    };
                }
                b'-' | b'0'..=b'9' | b't' | b'f' | b'n' => {
                    self.token.push(byte);
                    self.lex = Lex::Atom;
                }
                _ => return None,
            }
        }
        Some(())
    }

    fn finish_atom(&mut self) -> Option<()> {
        // Validate one scalar token at a time. Array data never accumulates.
        if !matches!(self.token.as_slice(), b"true" | b"false" | b"null") {
            serde_json::from_slice::<serde_json::Number>(&self.token).ok()?;
        }
        self.token.clear();
        self.lex = Lex::Start;
        self.accept(Token::Atom)
    }

    fn accept(&mut self, token: Token) -> Option<()> {
        use State::*;
        use Token::{Punctuation, String};

        match (self.stack.pop()?, token) {
            (Value(slot), token) => self.value(slot, token)?,
            (Key(_, true), Punctuation(b'}')) => {}
            (Key(slot, _), String(key)) => {
                let value = self.field(slot, key.as_deref().unwrap_or_default())?;
                self.stack.extend([ObjectNext(slot), Colon(value)]);
            }
            (Colon(slot), Punctuation(b':')) => self.stack.push(Value(slot)),
            (ObjectNext(slot), Punctuation(b',')) => self.stack.push(Key(slot, false)),
            (ObjectNext(_), Punctuation(b'}')) => {}
            (ArrayItem(_, true), Punctuation(b']')) => {}
            (ArrayItem(slot, _), token) => {
                self.stack.push(ArrayNext(slot));
                self.value(slot, token)?;
            }
            (ArrayNext(slot), Punctuation(b',')) => self.stack.push(ArrayItem(slot, false)),
            (ArrayNext(_), Punctuation(b']')) => {}
            _ => return None,
        }
        Some(())
    }

    fn value(&mut self, slot: Slot, token: Token) -> Option<()> {
        use Slot::*;
        use Token::*;

        match token {
            Punctuation(b'{') => self.stack.push(State::Key(
                if matches!(slot, Plan | Node(_) | Options(_) | Args(_)) {
                    slot
                } else {
                    Skip
                },
                true,
            )),
            Punctuation(b'[') => self.stack.push(State::ArrayItem(
                if matches!(slot, Plans) { Plan } else { Skip },
                true,
            )),
            String(value) => match slot {
                How(id) => self.joins[id].how = value,
                Suffix(id) => self.joins[id].suffix = value,
                Validation(id) => {
                    self.joins[id].validation = Some(match value.as_deref()? {
                        "ManyToMany" => JoinValidation::ManyToMany,
                        "ManyToOne" => JoinValidation::ManyToOne,
                        "OneToMany" => JoinValidation::OneToMany,
                        "OneToOne" => JoinValidation::OneToOne,
                        _ => return None,
                    });
                }
                _ => {}
            },
            Atom => {}
            _ => return None,
        }
        Some(())
    }

    fn field(&mut self, slot: Slot, key: &str) -> Option<Slot> {
        use Slot::*;

        Some(match (slot, key) {
            (Plan, "PipeWithSchema") => return None, // The callback can replace or reorder inputs.
            (Plan, "Join") => {
                let index = self.joins.len();
                // Reserve the parent before its children. Polars writes their options last.
                self.joins.push(Join::default());
                Node(Some(index))
            }
            (Plan, _) => Node(None),
            // Polars writes left before right and sequences inputs in traversal order.
            (Node(_), "dsl" | "input" | "input_left" | "input_right") => Plan,
            (Node(_), "inputs" | "contexts") => Plans,
            (Node(Some(id)), "options") => Options(id),
            (Options(id), "args") => Args(id),
            (Args(id), "how") => How(id),
            (Args(id), "suffix") => Suffix(id),
            (Args(id), "validation") => Validation(id),
            _ => Skip,
        })
    }

    fn finish(&mut self) -> Option<Vec<(JoinOptions, JoinValidation)>> {
        if matches!(self.lex, Lex::Atom) {
            self.finish_atom()?;
        }
        if !self.stack.is_empty() || !matches!(self.lex, Lex::Start) {
            return None;
        }
        mem::take(&mut self.joins)
            .into_iter()
            .filter(|join| matches!(join.how.as_deref(), Some("Left" | "Right")))
            .map(|join| {
                Some((
                    JoinOptions {
                        how: join.how?,
                        suffix: join.suffix?,
                    },
                    join.validation?,
                ))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deep_plan_extracts_join_options_across_writes() {
        let mut stream = Parser::default();
        for _ in 0..2_000 {
            stream.write(br#"{"Select":{"input":"#).unwrap();
        }
        let plan = br#"{"Join":{
            "input_left": {"DataFrameScan":{"df":[255,0,1,128]}},
            "input_right": {"Join":{
                "input_left": {"Scan":{}},
                "input_right": {"Scan":{}},
                "options":{"args":{"how":"Right","suffix":"_right","validation":"OneToMany"}}}},
            "options":{"args":{"how":"Left","suffix":"_\u2603\\\"","validation":"ManyToOne"}}}}"#;
        for byte in plan {
            stream.write(std::slice::from_ref(byte)).unwrap();
        }
        for _ in 0..2_000 {
            stream.write(b"}}").unwrap();
        }
        assert_eq!(
            stream.finish().unwrap(),
            vec![
                (
                    JoinOptions {
                        how: "Left".into(),
                        suffix: "_☃\\\"".into()
                    },
                    JoinValidation::ManyToOne
                ),
                (
                    JoinOptions {
                        how: "Right".into(),
                        suffix: "_right".into()
                    },
                    JoinValidation::OneToMany
                ),
            ]
        );
    }

    #[test]
    fn invalid_and_unreliable_plans_are_rejected() {
        for input in [
            r#"{"DataFrameScan":{"df":[1,]}}"#,
            r#"{"DataFrameScan":{"df":[1e+]}}"#,
            r#"{"DataFrameScan":{"df":[1 2]}}"#,
            r#"{"DataFrameScan":{"df":[00]}}"#,
            r#"{"Scan":{"unknown":"bad\q"}}"#,
            r#"{"Scan": {}"#,
            r#"{"Scan":{}} {"Scan":{}}"#,
            r#"{"Join":{"options":{"args":{"how":"Left","suffix":"_right"}}}}"#,
            r#"{"PipeWithSchema":{"input":{"Scan":{}}}}"#,
        ] {
            let mut stream = Parser::default();
            assert!(stream
                .write(input.as_bytes())
                .and_then(|()| stream.finish())
                .is_none());
        }
    }
}
